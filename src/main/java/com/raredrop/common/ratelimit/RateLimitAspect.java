package com.raredrop.common.ratelimit;

import com.raredrop.common.UserDTO;
import com.raredrop.common.UserHolder;
import jakarta.servlet.http.HttpServletRequest;
import lombok.extern.slf4j.Slf4j;
import org.aspectj.lang.ProceedingJoinPoint;
import org.aspectj.lang.annotation.Around;
import org.aspectj.lang.annotation.Aspect;
import org.aspectj.lang.reflect.MethodSignature;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.convert.DurationStyle;
import org.springframework.core.env.Environment;
import org.springframework.core.io.ClassPathResource;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;
import org.springframework.web.context.request.RequestContextHolder;
import org.springframework.web.context.request.ServletRequestAttributes;

import java.lang.reflect.Method;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * {@link RateLimit} 的实现：rate_limit.lua 一次判定本请求涉及的全部维度。
 * <p>IP 维度用 {@code request.getRemoteAddr()}；只有 remoteAddr 属于 {@code raredrop.ratelimit.trusted-proxies}
 * （即请求来自我们自己的 nginx）时才取 X-Forwarded-For 的最右值——最右值是 nginx 追加的真实对端，
 * 左边的都可能是客户端伪造的。直连的客户端带 XFF 一律忽略，换 XFF 绕不过 IP 限流。</p>
 */
@Slf4j
@Aspect
@Component
@ConditionalOnProperty(name = "raredrop.ratelimit.enabled", havingValue = "true", matchIfMissing = true)
public class RateLimitAspect {
    private static final DefaultRedisScript<Long> SCRIPT = new DefaultRedisScript<>();
    static {
        SCRIPT.setLocation(new ClassPathResource("lua/rate_limit.lua"));
        SCRIPT.setResultType(Long.class);
    }
    private static final String[] DIMS = {"user", "ip", "global"};

    private final StringRedisTemplate redis;
    private final Environment env;
    private final List<Cidr> trustedProxies;
    private final String memberPrefix = UUID.randomUUID() + ":";
    private final AtomicLong seq = new AtomicLong();
    /** 配置不支持运行时刷新，按方法缓存解析结果；下标对应 DIMS，null 表示该维度不限 */
    private final Map<Method, Limit[]> limitsByMethod = new ConcurrentHashMap<>();

    public RateLimitAspect(StringRedisTemplate redis, Environment env,
                           @Value("${raredrop.ratelimit.trusted-proxies:127.0.0.1/32,::1/128,172.16.0.0/12,10.0.0.0/8,192.168.0.0/16}")
                           String[] trustedProxies) {
        this.redis = redis;
        this.env = env;
        this.trustedProxies = Arrays.stream(trustedProxies).map(String::trim).filter(StringUtils::hasText)
                .map(Cidr::parse).toList();
    }

    @Around("@annotation(rateLimit)")
    public Object around(ProceedingJoinPoint pjp, RateLimit rateLimit) throws Throwable {
        Method method = ((MethodSignature) pjp.getSignature()).getMethod();
        Limit[] limits = limitsByMethod.computeIfAbsent(method, m -> resolve(rateLimit));
        List<String> keys = new ArrayList<>(DIMS.length);
        List<Limit> used = new ArrayList<>(DIMS.length);
        for (int i = 0; i < DIMS.length; i++) {
            String id = limits[i] == null ? null : identity(DIMS[i]);
            if (id == null) continue;
            keys.add("rd:rl:" + DIMS[i] + ":" + id + ":" + rateLimit.rule());
            used.add(limits[i]);
        }
        int rejected = acquire(keys, used);
        if (rejected > 0) throw new RateLimitException("rate limited: " + keys.get(rejected - 1));
        return pjp.proceed();
    }

    /** @return 0 放行，否则为第一个超限 key 的下标 + 1 */
    int acquire(List<String> keys, List<Limit> limits) {
        if (keys.isEmpty()) return 0;
        String[] args = new String[1 + 2 * limits.size()];
        args[0] = memberPrefix + seq.incrementAndGet();
        for (int i = 0; i < limits.size(); i++) {
            args[1 + 2 * i] = String.valueOf(limits.get(i).count());
            args[2 + 2 * i] = String.valueOf(limits.get(i).windowMs());
        }
        try {
            Long r = redis.execute(SCRIPT, keys, (Object[]) args);
            return r == null ? 0 : r.intValue();
        } catch (DataAccessException e) {
            // fail-open：Redis 故障时放行。限流只是保护层，库存正确性由 buy.lua / DB 条件扣减保证；
            // 代价是 Redis 故障期间失去限流保护（而抢购本身也依赖 Redis，届时下游会自行失败）。
            log.warn("rate limiter unavailable, allowing request: {}", e.getMessage());
            return 0;
        }
    }

    private Limit[] resolve(RateLimit rl) {
        String[] defaults = {rl.user(), rl.ip(), rl.global()};
        Limit[] limits = new Limit[DIMS.length];
        for (int i = 0; i < DIMS.length; i++) {
            limits[i] = Limit.parse(env.getProperty("raredrop.ratelimit.rules." + rl.rule() + "." + DIMS[i], defaults[i]));
        }
        return limits;
    }

    private String identity(String dim) {
        switch (dim) {
            case "user": {
                UserDTO u = UserHolder.getUser();
                return u == null ? null : String.valueOf(u.getId());
            }
            case "ip": {
                var attrs = RequestContextHolder.getRequestAttributes();
                return attrs instanceof ServletRequestAttributes s ? clientIp(s.getRequest()) : null;
            }
            default:
                return "all";
        }
    }

    String clientIp(HttpServletRequest request) {
        String remote = request.getRemoteAddr();
        String xff = request.getHeader("X-Forwarded-For");
        if (!StringUtils.hasText(xff) || !isTrustedProxy(remote)) return remote;
        String last = xff.substring(xff.lastIndexOf(',') + 1).trim();
        return last.isEmpty() ? remote : last;
    }

    private boolean isTrustedProxy(String ip) {
        byte[] addr = Cidr.toBytes(ip);
        return addr != null && trustedProxies.stream().anyMatch(c -> c.contains(addr));
    }

    /** 每个维度：窗口 windowMs 内最多 count 次。 */
    record Limit(long count, long windowMs) {
        /** "5/1s" → Limit(5, 1000)；空串 → null（不限）。 */
        static Limit parse(String spec) {
            if (!StringUtils.hasText(spec)) return null;
            String[] p = spec.split("/");
            if (p.length != 2) throw new IllegalStateException("bad rate limit spec: " + spec);
            Limit l = new Limit(Long.parseLong(p[0].trim()), DurationStyle.detectAndParse(p[1].trim()).toMillis());
            if (l.count <= 0 || l.windowMs <= 0) throw new IllegalStateException("bad rate limit spec: " + spec);
            return l;
        }
    }

    record Cidr(byte[] network, int prefix) {
        static Cidr parse(String cidr) {
            String[] p = cidr.split("/");
            byte[] net = toBytes(p[0]);
            if (net == null) throw new IllegalStateException("bad trusted proxy: " + cidr);
            return new Cidr(net, p.length > 1 ? Integer.parseInt(p[1]) : net.length * 8);
        }

        boolean contains(byte[] addr) {
            if (addr.length != network.length) return false;
            for (int bit = 0; bit < prefix; bit++) {
                int mask = 0x80 >> (bit % 8);
                if ((addr[bit / 8] & mask) != (network[bit / 8] & mask)) return false;
            }
            return true;
        }

        /** 只接受 IP 字面量（getRemoteAddr 给的就是字面量），含字母且非 IPv6 的视为非法，避免触发 DNS 解析。 */
        static byte[] toBytes(String ip) {
            if (ip == null || ip.isEmpty() || (!ip.contains(":") && !ip.matches("[0-9.]+"))) return null;
            try {
                return InetAddress.getByName(ip).getAddress();
            } catch (UnknownHostException e) {
                return null;
            }
        }
    }
}

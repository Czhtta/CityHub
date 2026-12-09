package com.raredrop.common.ratelimit;

import com.raredrop.common.RedisKeys;
import com.raredrop.common.Result;
import com.raredrop.common.ratelimit.RateLimitAspect.Limit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/** 真实 Redis 上的滑动窗口限流测试。 */
@SpringBootTest(properties = "raredrop.ratelimit.rules.t-cfg.user=2/1s")
@AutoConfigureMockMvc
@Import(RateLimitTest.Endpoints.class)
class RateLimitTest {

    @RestController
    static class Endpoints {
        @RateLimit(rule = "t-ip", ip = "3/10s")
        @GetMapping("/t/rl/ip")
        public Result ip() { return Result.ok(); }

        @RateLimit(rule = "t-user", user = "2/10s")
        @GetMapping("/t/rl/user")
        public Result user() { return Result.ok(); }

        /** 注解默认 10 次，配置覆盖为 2 次 */
        @RateLimit(rule = "t-cfg", user = "10/10s")
        @GetMapping("/t/rl/cfg")
        public Result cfg() { return Result.ok(); }
    }

    @Autowired RateLimitAspect aspect;
    @Autowired StringRedisTemplate redis;
    @Autowired MockMvc mvc;

    private final List<String> cleanup = new ArrayList<>();
    private final String run = UUID.randomUUID().toString().substring(0, 8);

    @AfterEach
    void clean() {
        for (String pattern : List.of("rd:rl:*:t-*", "rd:rl:test:" + run + "*")) {
            var keys = redis.keys(pattern);
            if (keys != null && !keys.isEmpty()) redis.delete(keys);
        }
        redis.delete(cleanup);
    }

    @Test
    void slidingWindowAllowsExactlyNAndSlides() throws Exception {
        String key = "rd:rl:test:" + run + ":slide";
        List<Limit> limit = List.of(new Limit(5, 1000));
        for (int i = 0; i < 3; i++) assertThat(aspect.acquire(List.of(key), limit)).isZero();
        Thread.sleep(500);
        for (int i = 0; i < 2; i++) assertThat(aspect.acquire(List.of(key), limit)).isZero();
        assertThat(aspect.acquire(List.of(key), limit)).isEqualTo(1);
        // 前 3 个滑出窗口，后 2 个仍在：只能再放 3 个
        Thread.sleep(650);
        for (int i = 0; i < 3; i++) assertThat(aspect.acquire(List.of(key), limit)).isZero();
        assertThat(aspect.acquire(List.of(key), limit)).isEqualTo(1);
        assertThat(redis.getExpire(key, TimeUnit.MILLISECONDS)).isBetween(1L, 2000L);
    }

    @Test
    void concurrentRequestsNeverExceedLimit() throws Exception {
        String key = "rd:rl:test:" + run + ":concurrent";
        List<Limit> limit = List.of(new Limit(100, 10_000));
        int threads = 64, perThread = 20;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch start = new CountDownLatch(1);
        AtomicInteger allowed = new AtomicInteger();
        CountDownLatch done = new CountDownLatch(threads);
        for (int t = 0; t < threads; t++) {
            pool.submit(() -> {
                try {
                    start.await();
                    for (int i = 0; i < perThread; i++) {
                        if (aspect.acquire(List.of(key), limit) == 0) allowed.incrementAndGet();
                    }
                } catch (InterruptedException ignored) {
                } finally {
                    done.countDown();
                }
            });
        }
        start.countDown();
        assertThat(done.await(30, TimeUnit.SECONDS)).isTrue();
        pool.shutdown();
        // 同一毫秒的请求 member 不冲突：ZSet 恰好 100 个成员，放行恰好 100 次
        assertThat(allowed.get()).isEqualTo(100);
        assertThat(redis.opsForZSet().zCard(key)).isEqualTo(100L);
    }

    @Test
    void rejectedRequestDoesNotConsumeOtherDimensions() {
        String userKey = "rd:rl:test:" + run + ":u", globalKey = "rd:rl:test:" + run + ":g";
        List<Limit> limits = List.of(new Limit(2, 10_000), new Limit(100, 10_000));
        assertThat(aspect.acquire(List.of(userKey, globalKey), limits)).isZero();
        assertThat(aspect.acquire(List.of(userKey, globalKey), limits)).isZero();
        assertThat(aspect.acquire(List.of(userKey, globalKey), limits)).isEqualTo(1);
        assertThat(redis.opsForZSet().zCard(globalKey)).isEqualTo(2L);
    }

    @Test
    void forwardedForIgnoredFromUntrustedRemote() throws Exception {
        String token = login(1001);
        for (int i = 0; i < 3; i++) callIp(token, "203.0.113.7", "1.1.1." + i).andExpect(status().isOk());
        // 直连客户端换 XFF 绕不过去
        callIp(token, "203.0.113.7", "1.1.1.99").andExpect(status().isTooManyRequests())
                .andExpect(jsonPath("$.errorMsg").value("请求过于频繁"));
        assertThat(redis.hasKey("rd:rl:ip:203.0.113.7:t-ip")).isTrue();
        assertThat(redis.keys("rd:rl:ip:1.1.1.*:t-ip")).isEmpty();
    }

    @Test
    void rightMostForwardedForUsedFromTrustedProxy() throws Exception {
        String token = login(1002);
        // 客户端伪造的左侧值在变，nginx 追加的最右值不变 → 按最右值限流
        for (int i = 0; i < 3; i++) {
            callIp(token, "172.18.0.5", "6.6.6." + i + ", 198.51.100.9").andExpect(status().isOk());
        }
        callIp(token, "172.18.0.5", "6.6.6.99, 198.51.100.9").andExpect(status().isTooManyRequests());
        // 不同真实客户端互不影响
        callIp(token, "172.18.0.5", "198.51.100.10").andExpect(status().isOk());
        assertThat(redis.hasKey("rd:rl:ip:198.51.100.9:t-ip")).isTrue();
        assertThat(redis.hasKey("rd:rl:ip:172.18.0.5:t-ip")).isFalse();
    }

    @Test
    void userDimensionKeyedByUser() throws Exception {
        String a = login(2001), b = login(2002);
        call("/t/rl/user", a).andExpect(status().isOk());
        call("/t/rl/user", a).andExpect(status().isOk());
        call("/t/rl/user", a).andExpect(status().isTooManyRequests());
        call("/t/rl/user", b).andExpect(status().isOk());
        assertThat(redis.opsForZSet().zCard("rd:rl:user:2001:t-user")).isEqualTo(2L);
        assertThat(redis.opsForZSet().zCard("rd:rl:user:2002:t-user")).isEqualTo(1L);
    }

    @Test
    void configOverridesAnnotationDefault() throws Exception {
        String token = login(3001);
        call("/t/rl/cfg", token).andExpect(status().isOk());
        call("/t/rl/cfg", token).andExpect(status().isOk());
        call("/t/rl/cfg", token).andExpect(status().isTooManyRequests());
    }

    private ResultActions callIp(String token, String remote, String xff) throws Exception {
        return mvc.perform(get("/t/rl/ip").header("authorization", token).header("X-Forwarded-For", xff)
                .with(r -> { r.setRemoteAddr(remote); return r; }));
    }

    private ResultActions call(String path, String token) throws Exception {
        return mvc.perform(get(path).header("authorization", token));
    }

    private String login(long userId) {
        String token = "t-" + run + "-" + userId;
        String key = RedisKeys.LOGIN_TOKEN + token;
        redis.opsForHash().putAll(key, Map.of("id", String.valueOf(userId), "nickName", "t", "role", "USER"));
        cleanup.add(key);
        return token;
    }
}

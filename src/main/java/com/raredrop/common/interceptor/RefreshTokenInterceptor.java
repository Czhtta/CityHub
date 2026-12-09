package com.raredrop.common.interceptor;

import cn.hutool.core.bean.BeanUtil;
import cn.hutool.core.util.StrUtil;
import com.raredrop.common.RedisKeys;
import com.raredrop.common.UserDTO;
import com.raredrop.common.UserHolder;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.web.servlet.HandlerInterceptor;

import java.util.Map;
import java.util.concurrent.TimeUnit;

/** 第一层：有 token 就把用户放进 ThreadLocal 并续期；不拦截。 */
public class RefreshTokenInterceptor implements HandlerInterceptor {
    public static final long TOKEN_TTL_MINUTES = 30;
    private final StringRedisTemplate redis;

    public RefreshTokenInterceptor(StringRedisTemplate redis) { this.redis = redis; }

    @Override
    public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler) {
        String token = request.getHeader("authorization");
        if (StrUtil.isBlank(token)) return true;
        String key = RedisKeys.LOGIN_TOKEN + token;
        Map<Object, Object> map = redis.opsForHash().entries(key);
        if (map.isEmpty()) return true;
        UserHolder.saveUser(BeanUtil.fillBeanWithMap(map, new UserDTO(), false));
        redis.expire(key, TOKEN_TTL_MINUTES, TimeUnit.MINUTES);
        return true;
    }

    @Override
    public void afterCompletion(HttpServletRequest request, HttpServletResponse response, Object handler, Exception ex) {
        // 线程池复用线程，不清理会串号
        UserHolder.removeUser();
    }
}

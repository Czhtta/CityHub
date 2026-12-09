package com.raredrop.common.config;

import com.raredrop.common.interceptor.AdminInterceptor;
import com.raredrop.common.interceptor.LoginInterceptor;
import com.raredrop.common.interceptor.RefreshTokenInterceptor;
import lombok.RequiredArgsConstructor;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.web.servlet.config.annotation.InterceptorRegistry;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;

@Configuration
@RequiredArgsConstructor
public class MvcConfig implements WebMvcConfigurer {
    private final StringRedisTemplate redis;

    @Override
    public void addInterceptors(InterceptorRegistry registry) {
        registry.addInterceptor(new RefreshTokenInterceptor(redis)).addPathPatterns("/**").order(0);
        registry.addInterceptor(new LoginInterceptor())
                .excludePathPatterns("/user/code", "/user/login", "/collection/**", "/pay/callback",
                        "/perf/**", "/actuator/**", "/error")
                .order(1);
        registry.addInterceptor(new AdminInterceptor()).addPathPatterns("/admin/**").order(2);
    }
}

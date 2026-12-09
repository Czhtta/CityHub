package com.raredrop.common.ratelimit;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * 滑动窗口限流，一次请求的所有维度在一个 Lua 调用里检查（任一维度超限则拒绝，且不占用其他维度的配额）。
 * 每个维度的取值形如 {@code <count>/<window>}（window 用 Spring Duration 简写：500ms、1s、1m），空串表示不限该维度。
 * 配置 {@code raredrop.ratelimit.rules.<rule>.user|ip|global} 优先于注解上的默认值，压测时无需改代码即可放宽。
 *
 * <pre>
 * &#064;RateLimit(rule = "buy", user = "5/1s", ip = "50/1s", global = "5000/1s")
 * </pre>
 * USER 维度取 {@code UserHolder} 的用户 id，未登录时跳过；IP 维度见 {@link RateLimitAspect}。
 * 超限抛 {@link RateLimitException}，返回 HTTP 429。
 */
@Target(ElementType.METHOD)
@Retention(RetentionPolicy.RUNTIME)
public @interface RateLimit {
    /** 规则名：Redis key {@code rd:rl:<dim>:<id>:<rule>} 的最后一段，也是配置项的 key。 */
    String rule();

    String user() default "";

    String ip() default "";

    String global() default "";
}

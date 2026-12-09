package com.raredrop.common.cache;

import com.raredrop.common.RedisKeys;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.listener.ChannelTopic;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;

/**
 * 跨实例失效广播：Redis Pub/Sub 频道 {@link RedisKeys#INVALIDATE_CHANNEL}，消息格式 {@code <prefix>:<arg>}。
 * Pub/Sub 也会投递给发布者自己的订阅，所以本实例发布的消息同样由本地 handler 处理。
 * Pub/Sub 不持久化：断线期间的消息会丢，订阅方必须给本地状态设 TTL 兜底（详情 60s、售罄 5s）。
 */
@Slf4j
@Component
public class InvalidationBus {
    private final StringRedisTemplate redis;
    private final RedisMessageListenerContainer container = new RedisMessageListenerContainer();
    private final Map<String, List<Consumer<String>>> handlers = new ConcurrentHashMap<>();

    public InvalidationBus(StringRedisTemplate redis, RedisConnectionFactory connectionFactory) {
        this.redis = redis;
        container.setConnectionFactory(connectionFactory);
        container.addMessageListener((message, pattern) ->
                dispatch(new String(message.getBody(), StandardCharsets.UTF_8)),
                new ChannelTopic(RedisKeys.INVALIDATE_CHANNEL));
        container.afterPropertiesSet();
        container.start(); // 有监听器时会等到 SUBSCRIBE 确认后才返回
    }

    public void publish(String message) {
        redis.convertAndSend(RedisKeys.INVALIDATE_CHANNEL, message);
    }

    /** 收到 {@code <prefix>:<arg>} 时以 arg 调用 handler。 */
    public void subscribe(String prefix, Consumer<String> handler) {
        handlers.computeIfAbsent(prefix, k -> new CopyOnWriteArrayList<>()).add(handler);
    }

    private void dispatch(String message) {
        int i = message.indexOf(':');
        if (i < 0) {
            log.warn("ignore malformed invalidation message: {}", message);
            return;
        }
        String arg = message.substring(i + 1);
        for (Consumer<String> h : handlers.getOrDefault(message.substring(0, i), List.of())) {
            try {
                h.accept(arg);
            } catch (RuntimeException e) {
                log.warn("invalidation handler failed, message={}", message, e);
            }
        }
    }

    @PreDestroy
    public void close() throws Exception {
        container.destroy();
    }
}

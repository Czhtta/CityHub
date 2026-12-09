package com.raredrop.collection;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.raredrop.common.RedisKeys;
import com.raredrop.common.cache.InvalidationBus;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.io.UncheckedIOException;
import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

/**
 * 藏品详情三级读取（spec §7）：Caffeine → Redis（逻辑过期）→ MySQL。
 * <ul>
 *   <li>Caffeine：{@code cache.get(k, loader)}，同一实例内同一 key 的并发 miss 只加载一次；不存在的 id 也缓存（Optional.empty）。</li>
 *   <li>Redis：值为 {@code {"expireAt":ms,"data":{...}}}，key 不设物理 TTL；逻辑过期后谁抢到 Redisson 锁谁重建，
 *       其余请求（含另一实例）直接返回旧值。不存在的 id 存空串 + 短随机 TTL 防穿透。</li>
 *   <li>失效：{@link #evict} 删 Redis 后广播 {@code detail:<cid>}，各实例删本地。</li>
 * </ul>
 */
@Component
public class CollectionDetailCache {
    static final String DETAIL_PREFIX = "detail";
    private static final long LOGICAL_TTL_MS = TimeUnit.MINUTES.toMillis(30);
    private static final long LOGICAL_JITTER_MS = TimeUnit.MINUTES.toMillis(5);
    private static final long NULL_TTL_SECONDS = 30;

    private final CollectionMapper mapper;
    private final StringRedisTemplate redis;
    private final RedissonClient redisson;
    private final InvalidationBus bus;
    private final ObjectMapper json;
    private final Cache<Long, Optional<CollectionVO>> local;

    record Envelope(long expireAt, CollectionVO data) {}

    public CollectionDetailCache(CollectionMapper mapper, StringRedisTemplate redis, RedissonClient redisson,
                                 InvalidationBus bus, ObjectMapper json,
                                 @Value("${raredrop.cache.local-ttl:60s}") Duration localTtl) {
        this.mapper = mapper;
        this.redis = redis;
        this.redisson = redisson;
        this.bus = bus;
        this.json = json;
        this.local = Caffeine.newBuilder().maximumSize(10_000).expireAfterWrite(localTtl).build();
        bus.subscribe(DETAIL_PREFIX, arg -> local.invalidate(Long.parseLong(arg)));
    }

    /** @return 详情，不存在返回 null */
    public CollectionVO get(long cid) {
        return local.get(cid, this::loadFromRedis).orElse(null);
    }

    /** 更新 DB 之后调用：删 Redis，再广播让所有实例（含本实例）删本地缓存。 */
    public void evict(long cid) {
        redis.delete(RedisKeys.collectionCache(cid));
        bus.publish(DETAIL_PREFIX + ":" + cid);
    }

    /** 预热：直接写 Redis 层（覆盖可能存在的空值占位），并让各实例本地缓存失效以看到新状态。 */
    public void preload(Collection c) {
        writeRedis(c.getId(), CollectionVO.of(c));
        bus.publish(DETAIL_PREFIX + ":" + c.getId());
    }

    private Optional<CollectionVO> loadFromRedis(Long cid) {
        String v = redis.opsForValue().get(RedisKeys.collectionCache(cid));
        // 硬 miss 不加锁：Caffeine 已保证每实例每 key 只有一个加载者，最多"实例数"次回源
        if (v == null) return loadFromDb(cid);
        if (v.isEmpty()) return Optional.empty();
        Envelope e = read(v);
        if (e.expireAt() > System.currentTimeMillis()) return Optional.of(e.data());
        RLock lock = redisson.getLock("rd:lock:collection:" + cid);
        if (!lock.tryLock()) return Optional.of(e.data());
        try {
            return loadFromDb(cid);
        } finally {
            lock.unlock();
        }
    }

    private Optional<CollectionVO> loadFromDb(long cid) {
        Collection c = mapper.selectById(cid);
        if (c == null) {
            long ttl = NULL_TTL_SECONDS + ThreadLocalRandom.current().nextLong(NULL_TTL_SECONDS);
            redis.opsForValue().set(RedisKeys.collectionCache(cid), "", ttl, TimeUnit.SECONDS);
            return Optional.empty();
        }
        CollectionVO vo = CollectionVO.of(c);
        writeRedis(cid, vo);
        return Optional.of(vo);
    }

    private void writeRedis(long cid, CollectionVO vo) {
        long expireAt = System.currentTimeMillis() + LOGICAL_TTL_MS
                + ThreadLocalRandom.current().nextLong(LOGICAL_JITTER_MS);
        try {
            redis.opsForValue().set(RedisKeys.collectionCache(cid), json.writeValueAsString(new Envelope(expireAt, vo)));
        } catch (JsonProcessingException ex) {
            throw new UncheckedIOException(ex);
        }
    }

    private Envelope read(String v) {
        try {
            return json.readValue(v, Envelope.class);
        } catch (JsonProcessingException ex) {
            throw new UncheckedIOException(ex);
        }
    }
}

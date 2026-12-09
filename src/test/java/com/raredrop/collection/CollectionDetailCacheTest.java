package com.raredrop.collection;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.raredrop.common.RedisKeys;
import com.raredrop.common.cache.InvalidationBus;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.test.web.servlet.MockMvc;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;

@SpringBootTest
@AutoConfigureMockMvc
class CollectionDetailCacheTest {
    @Autowired CollectionMapper mapper;
    @Autowired CollectionDetailCache beanCache;
    @Autowired StringRedisTemplate redis;
    @Autowired RedissonClient redisson;
    @Autowired InvalidationBus bus;
    @Autowired RedisConnectionFactory connectionFactory;
    @Autowired ObjectMapper json;
    @Autowired MockMvc mvc;

    /** 只统计 selectById，并放慢它，让并发 miss 真正重叠 */
    final AtomicInteger dbSelects = new AtomicInteger();
    CollectionMapper countingMapper;
    final List<InvalidationBus> otherBuses = new ArrayList<>();
    final List<Long> ids = new ArrayList<>();

    @BeforeEach
    void setUp() {
        countingMapper = (CollectionMapper) Proxy.newProxyInstance(CollectionMapper.class.getClassLoader(),
                new Class<?>[]{CollectionMapper.class}, (p, m, args) -> {
                    if (m.getName().equals("selectById")) {
                        dbSelects.incrementAndGet();
                        Thread.sleep(50);
                    }
                    try {
                        return m.invoke(mapper, args);
                    } catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                });
    }

    @AfterEach
    void tearDown() throws Exception {
        for (InvalidationBus b : otherBuses) b.close();
        for (Long id : ids) {
            mapper.deleteById(id);
            redis.delete(List.of(RedisKeys.collectionCache(id), RedisKeys.stock(id)));
        }
    }

    /** 一个"实例"：自己的 Caffeine + 自己的 Pub/Sub 订阅 */
    CollectionDetailCache newInstance() {
        InvalidationBus b = new InvalidationBus(redis, connectionFactory);
        otherBuses.add(b);
        return new CollectionDetailCache(countingMapper, redis, redisson, b, json, Duration.ofSeconds(60));
    }

    long insert(String name) {
        Collection c = new Collection().setName(name).setPrice(9900L).setTotalSupply(100).setStock(100)
                .setLimitPerUser(1).setState("DRAFT")
                .setBeginTime(LocalDateTime.now().plusHours(1).withNano(0))
                .setEndTime(LocalDateTime.now().plusHours(2).withNano(0));
        mapper.insert(c);
        ids.add(c.getId());
        redis.delete(RedisKeys.collectionCache(c.getId()));
        return c.getId();
    }

    @Test
    void concurrentFirstAccessHitsDbOnce() throws Exception {
        long id = insert("concurrent");
        CollectionDetailCache cache = newInstance();
        int threads = 32;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<CollectionVO>> results = new ArrayList<>();
        for (int i = 0; i < threads; i++) results.add(pool.submit(() -> { start.await(); return cache.get(id); }));
        start.countDown();
        for (Future<CollectionVO> f : results) assertThat(f.get(10, TimeUnit.SECONDS).name()).isEqualTo("concurrent");
        pool.shutdown();
        assertThat(dbSelects.get()).isEqualTo(1);

        // 另一个实例本地为空，但 Redis 已有：不再回源
        assertThat(newInstance().get(id).name()).isEqualTo("concurrent");
        assertThat(dbSelects.get()).isEqualTo(1);
        assertThat(redis.getExpire(RedisKeys.collectionCache(id))).isEqualTo(-1L); // 逻辑过期，无物理 TTL
    }

    @Test
    void evictClearsOtherInstanceLocalEntry() throws Exception {
        long id = insert("old");
        CollectionDetailCache other = newInstance();
        assertThat(other.get(id).name()).isEqualTo("old");
        assertThat(beanCache.get(id).name()).isEqualTo("old");

        mapper.updateById(new Collection().setId(id).setName("new"));
        assertThat(other.get(id).name()).isEqualTo("old"); // 本地缓存仍是旧值

        beanCache.evict(id);
        assertThat(eventually(() -> "new".equals(other.get(id).name()))).isTrue();
        // 发布者自己的本地缓存也被自己的广播清掉
        assertThat(eventually(() -> "new".equals(beanCache.get(id).name()))).isTrue();
    }

    @Test
    void missingIdCachedAsNull() {
        long id = ThreadLocalRandom.current().nextLong(1_000_000_000L, 2_000_000_000L);
        ids.add(id);
        assertThat(newInstance().get(id)).isNull();
        assertThat(dbSelects.get()).isEqualTo(1);
        assertThat(redis.opsForValue().get(RedisKeys.collectionCache(id))).isEmpty();
        assertThat(redis.getExpire(RedisKeys.collectionCache(id))).isBetween(1L, 60L);
        // 新实例（本地为空）命中 Redis 空值，不回源
        assertThat(newInstance().get(id)).isNull();
        assertThat(dbSelects.get()).isEqualTo(1);
    }

    @Test
    void expiredEntryReturnsStaleWhileAnotherHolderRebuilds() throws Exception {
        long id = insert("fresh");
        CollectionVO stale = CollectionVO.of(mapper.selectById(id).setName("stale"));
        redis.opsForValue().set(RedisKeys.collectionCache(id),
                json.writeValueAsString(new CollectionDetailCache.Envelope(System.currentTimeMillis() - 1, stale)));

        // 别人持有重建锁：返回旧值，不回源
        RLock lock = redisson.getLock("rd:lock:collection:" + id);
        ExecutorService holder = Executors.newSingleThreadExecutor();
        holder.submit((Runnable) lock::lock).get();
        try {
            assertThat(newInstance().get(id).name()).isEqualTo("stale");
            assertThat(dbSelects.get()).isZero();
        } finally {
            holder.submit((Runnable) lock::unlock).get();
            holder.shutdown();
        }
        // 抢到锁的请求重建
        assertThat(newInstance().get(id).name()).isEqualTo("fresh");
        assertThat(dbSelects.get()).isEqualTo(1);
        var env = json.readValue(redis.opsForValue().get(RedisKeys.collectionCache(id)), CollectionDetailCache.Envelope.class);
        assertThat(env.expireAt()).isGreaterThan(System.currentTimeMillis());
    }

    @Test
    void preloadWritesRedisAndInvalidatesLocalNull() throws Exception {
        long id = insert("preheat");
        CollectionDetailCache other = newInstance();
        redis.opsForValue().set(RedisKeys.collectionCache(id), "", 60, TimeUnit.SECONDS); // 早先探测留下的空值
        assertThat(other.get(id)).isNull(); // 本地也记了空值
        beanCache.preload(mapper.selectById(id));
        assertThat(eventually(() -> other.get(id) != null)).isTrue();
        assertThat(redis.getExpire(RedisKeys.collectionCache(id))).isEqualTo(-1L);
    }

    @Test
    void controllerEndpoints() throws Exception {
        long id = insert("api");
        mvc.perform(get("/collection/" + id)).andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.data.name").value("api")).andExpect(jsonPath("$.data.stock").doesNotExist());
        mvc.perform(get("/collection/" + (id + 1_000_000_000L))).andExpect(jsonPath("$.errorMsg").value("藏品不存在"));
        redis.delete(RedisKeys.collectionCache(id + 1_000_000_000L));

        mvc.perform(get("/collection/" + id + "/stock")).andExpect(jsonPath("$.success").value(false));
        redis.opsForValue().set(RedisKeys.stock(id), "42");
        mvc.perform(get("/collection/" + id + "/stock")).andExpect(jsonPath("$.data").value(42));
    }

    static boolean eventually(BooleanSupplier cond) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 3000;
        while (System.currentTimeMillis() < deadline) {
            if (cond.getAsBoolean()) return true;
            Thread.sleep(20);
        }
        return false;
    }
}

package com.raredrop.common.cache;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 本地售罄标记：抢购前命中则直接返回"已售罄"，挡住打向 Redis 的无效流量。
 * 每个标记只活 {@code raredrop.soldout.ttl}（默认 5s），回补库存的广播丢了也只会误判几秒。
 */
@Component
public class SoldOutMarker {
    static final String CLEAR_PREFIX = "soldout-clear";

    private final ConcurrentHashMap<Long, Long> expiresAt = new ConcurrentHashMap<>();
    private final InvalidationBus bus;
    private final long ttlMillis;

    public SoldOutMarker(InvalidationBus bus, @Value("${raredrop.soldout.ttl:5s}") Duration ttl) {
        this.bus = bus;
        this.ttlMillis = ttl.toMillis();
        bus.subscribe(CLEAR_PREFIX, arg -> expiresAt.remove(Long.parseLong(arg)));
    }

    public boolean isSoldOut(long cid) {
        Long exp = expiresAt.get(cid);
        if (exp == null) return false;
        if (exp > System.currentTimeMillis()) return true;
        expiresAt.remove(cid, exp);
        return false;
    }

    public void mark(long cid) {
        expiresAt.put(cid, System.currentTimeMillis() + ttlMillis);
    }

    /** 库存回补后调用：清本地，并广播让所有实例（含本实例）清除。 */
    public void clearEverywhere(long cid) {
        expiresAt.remove(cid);
        bus.publish(CLEAR_PREFIX + ":" + cid);
    }
}

package com.raredrop.collection;

import java.time.LocalDateTime;

/** 藏品详情（可缓存的静态部分）。剩余库存不在这里：它只从 Redis 实时读，永不进本地缓存。 */
public record CollectionVO(Long id, String name, String cover, String description, Long price,
                           Integer totalSupply, Integer limitPerUser,
                           LocalDateTime beginTime, LocalDateTime endTime, String state) {

    public static CollectionVO of(Collection c) {
        return new CollectionVO(c.getId(), c.getName(), c.getCover(), c.getDescription(), c.getPrice(),
                c.getTotalSupply(), c.getLimitPerUser(), c.getBeginTime(), c.getEndTime(), c.getState());
    }
}

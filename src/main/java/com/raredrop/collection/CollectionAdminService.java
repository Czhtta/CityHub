package com.raredrop.collection;

import com.baomidou.mybatisplus.core.conditions.update.LambdaUpdateWrapper;
import com.raredrop.common.BizException;
import com.raredrop.inventory.RedisInventory;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

/** 藏品管理：创建（DRAFT）→ 预热上架（ON，只能一次）→ 下架（OFF）。 */
@Service
@RequiredArgsConstructor
public class CollectionAdminService {
    private final CollectionMapper mapper;
    private final RedisInventory inventory;
    private final CollectionDetailCache detailCache;

    public long create(CollectionForm f) {
        if (f == null || f.name() == null || f.name().isBlank()) throw new BizException("名称不能为空");
        if (f.price() == null || f.price() < 0) throw new BizException("价格不合法");
        if (f.totalSupply() == null || f.totalSupply() <= 0) throw new BizException("发行量必须为正数");
        if (f.limitPerUser() == null || f.limitPerUser() <= 0) throw new BizException("限购数必须为正数");
        if (f.beginTime() == null || f.endTime() == null || !f.endTime().isAfter(f.beginTime())) {
            throw new BizException("开售时间不合法");
        }
        Collection c = new Collection().setName(f.name()).setCover(f.cover()).setDescription(f.description())
                .setPrice(f.price()).setTotalSupply(f.totalSupply()).setStock(f.totalSupply())
                .setLimitPerUser(f.limitPerUser()).setBeginTime(f.beginTime()).setEndTime(f.endTime()).setState("DRAFT");
        mapper.insert(c);
        return c.getId();
    }

    /** 开售前把库存、时间窗、限购、状态写进 Redis。状态 CAS 保证只预热一次：在售期间 Redis 库存不能被 DB 覆盖。 */
    public void preheat(long id) {
        int n = mapper.update(null, new LambdaUpdateWrapper<Collection>()
                .set(Collection::getState, "ON").eq(Collection::getId, id).eq(Collection::getState, "DRAFT"));
        Collection c = mapper.selectById(id);
        // 允许重试：DB 已是 ON 但 Redis 一个 key 都没写进去（上次预热写 Redis 失败）。在售中的数据绝不覆盖。
        if (n == 0 && !(c != null && "ON".equals(c.getState()) && inventory.isEmpty(id))) {
            throw new BizException("藏品不存在或已预热");
        }
        inventory.preheat(c);
        detailCache.preload(c);
    }

    public void takeOff(long id) {
        int n = mapper.update(null, new LambdaUpdateWrapper<Collection>()
                .set(Collection::getState, "OFF").eq(Collection::getId, id).eq(Collection::getState, "ON"));
        if (n == 0) throw new BizException("藏品不在售");
        inventory.setState(id, "OFF");
        detailCache.evict(id);
    }
}

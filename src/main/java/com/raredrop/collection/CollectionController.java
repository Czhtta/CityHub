package com.raredrop.collection;

import com.raredrop.common.RedisKeys;
import com.raredrop.common.Result;
import lombok.RequiredArgsConstructor;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/** 公开接口，免登录（MvcConfig 已放行 /collection/**）。 */
@RestController
@RequestMapping("/collection")
@RequiredArgsConstructor
public class CollectionController {
    private final CollectionDetailCache detailCache;
    private final StringRedisTemplate redis;

    @GetMapping("/{id}")
    public Result detail(@PathVariable long id) {
        CollectionVO vo = detailCache.get(id);
        return vo == null ? Result.fail("藏品不存在") : Result.ok(vo);
    }

    /** 剩余库存只读 Redis，不进本地缓存。 */
    @GetMapping("/{id}/stock")
    public Result stock(@PathVariable long id) {
        String stock = redis.opsForValue().get(RedisKeys.stock(id));
        return stock == null ? Result.fail("藏品未预热") : Result.ok(Integer.parseInt(stock));
    }
}

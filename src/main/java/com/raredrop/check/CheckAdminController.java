package com.raredrop.check;

import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.raredrop.common.Result;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.*;

/** 对账运维接口（/admin/** 由 LoginInterceptor 校验 ADMIN 角色）。 */
@RestController
@RequestMapping("/admin/check")
@RequiredArgsConstructor
public class CheckAdminController {
    private final ReconcileService reconcileService;
    private final CheckRecordMapper checkMapper;

    @PostMapping("/{cid}")
    public Result reconcile(@PathVariable("cid") long cid) {
        return Result.ok(reconcileService.reconcile(cid));
    }

    @GetMapping("/{cid}/records")
    public Result records(@PathVariable("cid") long cid) {
        return Result.ok(checkMapper.selectList(new LambdaQueryWrapper<CheckRecord>()
                .eq(CheckRecord::getCollectionId, cid).orderByDesc(CheckRecord::getId).last("LIMIT 200")));
    }
}

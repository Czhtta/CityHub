package com.raredrop.trade;

import com.raredrop.common.Result;
import com.raredrop.common.UserHolder;
import com.raredrop.common.ratelimit.RateLimit;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/trade")
@RequiredArgsConstructor
public class TradeController {
    private final TradeService tradeService;

    /** 限流数值可被 raredrop.ratelimit.rules.buy.* 覆盖（压测 profile 放开 IP / 全局）。 */
    @RateLimit(rule = "buy", user = "5/1s", ip = "50/1s", global = "5000/1s")
    @PostMapping("/buy")
    public Result buy(@RequestBody BuyRequest req) {
        return Result.ok(tradeService.buy(UserHolder.getUser().getId(), req));
    }
}

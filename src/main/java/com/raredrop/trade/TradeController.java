package com.raredrop.trade;

import com.raredrop.common.Result;
import com.raredrop.common.UserHolder;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/trade")
@RequiredArgsConstructor
public class TradeController {
    private final TradeService tradeService;

    @PostMapping("/buy")
    public Result buy(@RequestBody BuyRequest req) {
        return Result.ok(tradeService.buy(UserHolder.getUser().getId(), req));
    }
}

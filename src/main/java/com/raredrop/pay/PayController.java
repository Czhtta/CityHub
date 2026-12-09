package com.raredrop.pay;

import com.raredrop.common.Result;
import com.raredrop.common.UserHolder;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.security.MessageDigest;
import java.nio.charset.StandardCharsets;

@RestController
@RequestMapping("/pay")
@RequiredArgsConstructor
public class PayController {
    private final PayService payService;

    @Value("${raredrop.pay.callback-secret}")
    private String callbackSecret;

    public record Callback(Long orderId, String tradeNo, Long amount) {}

    @PostMapping("/{orderId}")
    public Result pay(@PathVariable("orderId") long orderId) {
        return Result.ok(payService.pay(UserHolder.getUser().getId(), orderId));
    }

    /** 渠道回调不走登录态；模拟用共享密钥代替验签。 */
    @PostMapping("/callback")
    public ResponseEntity<Result> callback(@RequestHeader(value = "X-Pay-Secret", required = false) String secret,
                                           @RequestBody Callback cb) {
        if (secret == null || !MessageDigest.isEqual(secret.getBytes(StandardCharsets.UTF_8),
                callbackSecret.getBytes(StandardCharsets.UTF_8))) {
            return ResponseEntity.status(HttpStatus.FORBIDDEN).body(Result.fail("invalid signature"));
        }
        if (cb.orderId() == null || cb.tradeNo() == null || cb.amount() == null) {
            return ResponseEntity.badRequest().body(Result.fail("参数不完整"));
        }
        return ResponseEntity.ok(Result.ok(payService.onCallback(cb.orderId(), cb.tradeNo(), cb.amount())));
    }
}

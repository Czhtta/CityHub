package com.raredrop.perf;

import com.raredrop.common.Result;
import lombok.RequiredArgsConstructor;
import org.springframework.context.annotation.Profile;
import org.springframework.web.bind.annotation.*;

/** 压测造数接口，仅 perf profile。/perf/** 已在 MvcConfig 排除登录。 */
@RestController
@RequestMapping("/perf")
@Profile("perf")
@RequiredArgsConstructor
public class PerfController {
    private static final int MAX_USERS = 100_000;
    private final PerfService perf;

    @PostMapping(value = "/users", produces = "text/csv;charset=UTF-8")
    public String users(@RequestParam int count) {
        if (count < 1 || count > MAX_USERS) throw new IllegalArgumentException("count must be in [1," + MAX_USERS + "]");
        return String.join("\n", perf.createUsersWithTokens(count)) + "\n";
    }

    @GetMapping(value = "/admin-token", produces = "text/plain;charset=UTF-8")
    public String adminToken() { return perf.adminToken(); }

    @PostMapping("/reset")
    public Result reset() {
        perf.reset();
        return Result.ok();
    }
}

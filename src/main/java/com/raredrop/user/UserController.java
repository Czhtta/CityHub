package com.raredrop.user;

import com.raredrop.common.Result;
import com.raredrop.common.UserHolder;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/user")
@RequiredArgsConstructor
public class UserController {
    private final UserService userService;

    @PostMapping("/code")
    public Result sendCode(@RequestParam("phone") String phone) {
        userService.sendCode(phone);
        return Result.ok();
    }

    @PostMapping("/login")
    public Result login(@RequestBody LoginForm form) {
        return Result.ok(userService.login(form));
    }

    @GetMapping("/me")
    public Result me() {
        return Result.ok(UserHolder.getUser());
    }
}

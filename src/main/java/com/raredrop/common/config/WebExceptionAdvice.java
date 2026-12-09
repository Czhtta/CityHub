package com.raredrop.common.config;

import com.raredrop.common.BizException;
import com.raredrop.common.Result;
import lombok.extern.slf4j.Slf4j;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

@Slf4j
@RestControllerAdvice
public class WebExceptionAdvice {

    @ExceptionHandler({BizException.class, IllegalArgumentException.class})
    public Result handleBiz(RuntimeException e) {
        return Result.fail(e.getMessage());
    }

    @ExceptionHandler(RuntimeException.class)
    public Result handleRuntime(RuntimeException e) {
        log.error("unexpected error", e);
        return Result.fail("服务器异常");
    }
}

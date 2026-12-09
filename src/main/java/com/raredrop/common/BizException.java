package com.raredrop.common;

/** 业务校验失败，返回给用户的提示，不打错误日志。 */
public class BizException extends RuntimeException {
    public BizException(String message) { super(message); }
}

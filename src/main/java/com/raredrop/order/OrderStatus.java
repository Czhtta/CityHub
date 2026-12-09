package com.raredrop.order;

public final class OrderStatus {
    private OrderStatus() {}
    public static final String PROCESSING = "PROCESSING"; // 只存在于 Redis 状态标记
    public static final String WAIT_PAY = "WAIT_PAY";
    public static final String PAID = "PAID";
    public static final String CLOSED = "CLOSED";
    public static final String FAILED = "FAILED";

    public static final String CLOSE_USER_CANCEL = "USER_CANCEL";
    public static final String CLOSE_TIMEOUT = "TIMEOUT";
    public static final String CLOSE_PAY_CHECK = "PAY_CHECK";
}

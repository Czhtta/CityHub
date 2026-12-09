package com.raredrop.trade;

public final class Topics {
    private Topics() {}
    public static final String ORDER_CREATE = "rd-order-create";
    public static final String ORDER_CLOSE = "rd-order-close";
    public static final String ORDER_TIMEOUT = "rd-order-timeout";

    public static final String CG_CREATE = "rd-order-create-cg";
    public static final String CG_CLOSE = "rd-order-close-cg";
    public static final String CG_TIMEOUT = "rd-order-timeout-cg";

    /** 事务消息类型头：一个模板只能绑定一个事务监听器，按头分发（ADR-002）。 */
    public static final String TX_TYPE = "TX_TYPE";
    public static final String TX_BUY = "BUY";
    public static final String TX_CLOSE = "CLOSE";
}

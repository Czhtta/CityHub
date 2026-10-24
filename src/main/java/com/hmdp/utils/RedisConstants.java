package com.hmdp.utils;

public class RedisConstants {
    public static final String LOGIN_CODE_KEY = "login:code:";
    public static final Long LOGIN_CODE_TTL = 2L;
    public static final String LOGIN_USER_KEY = "login:token:";
    public static final Long LOGIN_USER_TTL = 36000L;

    public static final Long CACHE_NULL_TTL = 2L;

    public static final Long CACHE_SHOP_TTL = 30L;
    public static final String CACHE_SHOP_KEY = "cache:shop:";

    public static final String LOCK_SHOP_KEY = "lock:shop:";
    public static final Long LOCK_SHOP_TTL = 10L;

    public static final String SECKILL_STOCK_KEY = "seckill:stock:";
    /** 秒杀已下单用户集合（一人一单校验），key 后缀为 voucherId */
    public static final String SECKILL_ORDER_KEY = "seckill:order:";
    /** 秒杀预占归属 Hash：userId -> orderId，key 后缀为 voucherId */
    public static final String SECKILL_RESERVATION_KEY = "seckill:reservation:";
    /** 按订单号保留预占事务结果，释放当前预占时不能删除。 */
    public static final String SECKILL_TRANSACTION_KEY = "seckill:transaction:";
    public static final String BLOG_LIKED_KEY = "blog:liked:";
    public static final String FEED_KEY = "feed:";
    public static final String SHOP_GEO_KEY = "shop:geo:";
    public static final String USER_SIGN_KEY = "sign:";

    public static final String SHOP_TYPE_KEY = "shop_type:";
    public static final Long SHOP_TYPE_LONG=10L;
}

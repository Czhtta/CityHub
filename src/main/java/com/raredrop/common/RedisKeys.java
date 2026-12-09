package com.raredrop.common;

import java.util.List;

/** Redis key 约定见 docs/spec.md §3。同一藏品的 key 用 {cid} hash tag 落在同一个 slot。 */
public final class RedisKeys {
    private RedisKeys() {}

    public static final String LOGIN_CODE = "rd:login:code:";
    public static final String LOGIN_TOKEN = "rd:login:token:";

    public static String stock(long cid) { return "nft:{" + cid + "}:stock"; }
    public static String meta(long cid) { return "nft:{" + cid + "}:meta"; }
    public static String buyers(long cid) { return "nft:{" + cid + "}:buyers"; }
    public static String flow(long cid) { return "nft:{" + cid + "}:flow"; }

    /** buy.lua / undo.lua 的 KEYS 顺序 */
    public static List<String> buyKeys(long cid) { return List.of(stock(cid), meta(cid), buyers(cid), flow(cid)); }

    public static String orderStatus(long orderId) { return "rd:order:" + orderId; }
    public static String collectionCache(long cid) { return "rd:cache:collection:" + cid; }

    public static final String INVALIDATE_CHANNEL = "rd:invalidate";
}

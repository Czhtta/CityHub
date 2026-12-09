package com.raredrop.trade;

/** 落库消息（半消息）内容：订单号、用户、藏品、数量、价格快照。 */
public record OrderMessage(long orderId, long userId, long collectionId, int qty, long amount) {}

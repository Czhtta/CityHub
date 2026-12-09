package com.raredrop.trade;

public record CloseMessage(long orderId, long userId, long collectionId, int qty, String closeType) {}

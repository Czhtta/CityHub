package com.raredrop.trade;

/** orderId 用字符串返回，避免前端 JS 大整数精度丢失。 */
public record BuyResponse(String orderId, String status) {}

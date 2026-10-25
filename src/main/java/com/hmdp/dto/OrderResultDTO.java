package com.hmdp.dto;

/** 订单号使用字符串，避免浏览器丢失 Long 精度。 */
public record OrderResultDTO(String orderId, String state, String reason, Integer orderStatus) {
}

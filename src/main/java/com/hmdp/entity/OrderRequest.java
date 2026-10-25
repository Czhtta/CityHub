package com.hmdp.entity;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;

import java.time.LocalDateTime;

@Data
@TableName("tb_order_request")
public class OrderRequest {
    @TableId(type = IdType.INPUT)
    private Long orderId;
    private Long userId;
    private Long voucherId;
    private String state;
    private String reason;
    private Boolean releasePending;
    private LocalDateTime nextAttemptTime;
}

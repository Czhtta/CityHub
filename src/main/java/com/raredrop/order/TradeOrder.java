package com.raredrop.order;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;
import lombok.experimental.Accessors;

import java.time.LocalDateTime;

@Data
@Accessors(chain = true)
@TableName("trade_order")
public class TradeOrder {
    @TableId(type = IdType.INPUT)
    private Long id;
    private Long userId;
    private Long collectionId;
    private Integer qty;
    private Long amount;
    private String status;
    private String closeType;
    private LocalDateTime expireAt;
    private LocalDateTime payTime;
    private LocalDateTime createTime;
    private LocalDateTime updateTime;
}

package com.raredrop.inventory;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;
import lombok.experimental.Accessors;

import java.time.LocalDateTime;

@Data
@Accessors(chain = true)
@TableName("inventory_flow")
public class InventoryFlow {
    @TableId(type = IdType.AUTO)
    private Long id;
    private Long collectionId;
    private Long orderId;
    private String opType;
    private Integer qty;
    private LocalDateTime createTime;
}

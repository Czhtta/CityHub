package com.raredrop.check;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;
import lombok.experimental.Accessors;

import java.time.LocalDateTime;

@Data
@Accessors(chain = true)
@TableName("check_record")
public class CheckRecord {
    @TableId(type = IdType.AUTO)
    private Long id;
    private Long collectionId;
    private Long orderId;
    private String diffType;
    private String status;
    private String detail;
    private LocalDateTime createTime;
    private LocalDateTime updateTime;
}

package com.raredrop.check;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;

@Mapper
public interface CheckRecordMapper extends BaseMapper<CheckRecord> {
    /** (order_id, diff_type) 唯一：同一差异只登记一次。 */
    @Insert("INSERT IGNORE INTO check_record(collection_id, order_id, diff_type, status, detail) " +
            "VALUES(#{collectionId}, #{orderId}, #{diffType}, #{status}, #{detail})")
    int insertIgnore(CheckRecord r);
}

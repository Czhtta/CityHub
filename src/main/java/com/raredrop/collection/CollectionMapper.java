package com.raredrop.collection;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Update;

@Mapper
public interface CollectionMapper extends BaseMapper<Collection> {

    /** 条件扣减：数据库层兜底防超卖，影响 0 行说明 Redis 与 DB 已不一致。 */
    @Update("UPDATE collection SET stock = stock - #{qty} WHERE id = #{id} AND stock >= #{qty}")
    int deduct(@Param("id") long id, @Param("qty") int qty);

    @Update("UPDATE collection SET stock = stock + #{qty} WHERE id = #{id}")
    int restock(@Param("id") long id, @Param("qty") int qty);
}

package com.raredrop.order;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import org.apache.ibatis.annotations.*;

import java.util.List;

@Mapper
public interface TradeOrderMapper extends BaseMapper<TradeOrder> {

    @Insert("INSERT IGNORE INTO trade_order(id, user_id, collection_id, qty, amount, status, expire_at) " +
            "VALUES(#{id}, #{userId}, #{collectionId}, #{qty}, #{amount}, #{status}, #{expireAt})")
    int insertIgnore(TradeOrder order);

    /** 状态条件更新（CAS）：支付、取消、关单靠它互斥。 */
    @Update("UPDATE trade_order SET status = 'CLOSED', close_type = #{type} WHERE id = #{id} AND status = 'WAIT_PAY'" +
            " AND (#{type} <> 'TIMEOUT' OR expire_at <= NOW())")
    int close(@Param("id") long id, @Param("type") String type);

    @Update("UPDATE trade_order SET status = 'PAID', pay_time = NOW() WHERE id = #{id} AND status = 'WAIT_PAY'")
    int markPaid(@Param("id") long id);

    /** 超时扫描：游标分页（id > lastId），不用 offset——边扫边关时 offset 会漏单。 */
    @Select("SELECT id FROM trade_order WHERE status = 'WAIT_PAY' AND expire_at <= NOW() AND id > #{lastId} " +
            "ORDER BY id LIMIT #{limit}")
    List<Long> findExpired(@Param("lastId") long lastId, @Param("limit") int limit);

    /** 已关单但 DB 没有回补流水（关单消息丢了）：LEFT JOIN 找缺失，同样游标分页。 */
    @Select("SELECT o.* FROM trade_order o LEFT JOIN inventory_flow f ON f.order_id = o.id AND f.op_type = 'INCREASE' " +
            "WHERE o.status = 'CLOSED' AND f.id IS NULL AND o.update_time <= NOW() - INTERVAL 1 MINUTE AND o.id > #{lastId} " +
            "ORDER BY o.id LIMIT #{limit}")
    List<TradeOrder> findClosedWithoutRestock(@Param("lastId") long lastId, @Param("limit") int limit);

    @Select("SELECT COALESCE(SUM(qty), 0) FROM trade_order WHERE user_id = #{userId} AND collection_id = #{cid} " +
            "AND status IN ('WAIT_PAY', 'PAID')")
    int sumValidQty(@Param("userId") long userId, @Param("cid") long cid);
}

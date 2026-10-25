package com.hmdp.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.hmdp.entity.OrderRequest;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.util.List;

public interface OrderRequestMapper extends BaseMapper<OrderRequest> {
    @Insert("INSERT INTO tb_order_request(order_id, user_id, voucher_id, state) "
            + "VALUES(#{orderId}, #{userId}, #{voucherId}, 'PROCESSING') "
            + "ON DUPLICATE KEY UPDATE order_id = order_id")
    void ensureRequest(Long orderId, Long userId, Long voucherId);

    @Select("SELECT * FROM tb_order_request WHERE order_id = #{orderId} FOR UPDATE")
    OrderRequest lock(Long orderId);

    @Update("UPDATE tb_order_request SET state = #{state}, reason = #{reason} WHERE order_id = #{orderId}")
    int finish(Long orderId, String state, String reason);

    @Update("UPDATE tb_order_request SET release_pending = 1, next_attempt_time = CURRENT_TIMESTAMP "
            + "WHERE order_id = #{orderId}")
    int scheduleRelease(Long orderId);

    @Select("SELECT * FROM tb_order_request WHERE release_pending = 1 "
            + "AND next_attempt_time <= CURRENT_TIMESTAMP ORDER BY next_attempt_time, order_id LIMIT 100")
    List<OrderRequest> pendingReleases();

    @Update("UPDATE tb_order_request SET release_pending = 0 WHERE order_id = #{orderId} AND release_pending = 1")
    int completeRelease(Long orderId);

    @Update("UPDATE tb_order_request SET next_attempt_time = DATE_ADD(CURRENT_TIMESTAMP, INTERVAL 30 SECOND) "
            + "WHERE order_id = #{orderId} AND release_pending = 1")
    int retryRelease(Long orderId);
}

package com.raredrop.pay;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

@Mapper
public interface PayOrderMapper extends BaseMapper<PayOrder> {
    @Select("SELECT * FROM pay_order WHERE channel_trade_no = #{tradeNo}")
    PayOrder findByTradeNo(@Param("tradeNo") String tradeNo);

    @Update("UPDATE pay_order SET status = 'REFUNDED' WHERE channel_trade_no = #{tradeNo} AND status = 'PAID'")
    int refund(@Param("tradeNo") String tradeNo);
}

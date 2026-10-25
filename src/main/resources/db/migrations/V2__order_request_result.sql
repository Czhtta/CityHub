-- 已有库在 V1 后执行；仅新增表，不修改历史订单或库存。
CREATE TABLE `tb_order_request` (
  `order_id` bigint NOT NULL,
  `user_id` bigint NOT NULL,
  `voucher_id` bigint NOT NULL,
  `state` varchar(16) NOT NULL,
  `reason` varchar(128) DEFAULT NULL,
  `release_pending` tinyint(1) NOT NULL DEFAULT 0,
  `next_attempt_time` datetime NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (`order_id`),
  KEY `idx_release_pending` (`release_pending`, `next_attempt_time`, `order_id`),
  CONSTRAINT `chk_order_request_state` CHECK (`state` IN ('PROCESSING', 'CREATED', 'REJECTED'))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

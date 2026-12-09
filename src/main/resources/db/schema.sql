-- RareDrop schema（MySQL 8.4）。见 docs/spec.md §2。
CREATE DATABASE IF NOT EXISTS raredrop DEFAULT CHARACTER SET utf8mb4;
USE raredrop;

CREATE TABLE IF NOT EXISTS `user` (
  `id` bigint NOT NULL AUTO_INCREMENT,
  `phone` varchar(16) NOT NULL,
  `nick_name` varchar(32) NOT NULL,
  `role` varchar(8) NOT NULL DEFAULT 'USER',
  `create_time` datetime NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_phone` (`phone`)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS `collection` (
  `id` bigint NOT NULL AUTO_INCREMENT,
  `name` varchar(64) NOT NULL,
  `cover` varchar(255) DEFAULT NULL,
  `description` varchar(1024) DEFAULT NULL,
  `price` bigint NOT NULL COMMENT '单位：分',
  `total_supply` int NOT NULL,
  `stock` int NOT NULL,
  `begin_time` datetime NOT NULL,
  `end_time` datetime NOT NULL,
  `limit_per_user` int NOT NULL DEFAULT 1,
  `state` varchar(8) NOT NULL DEFAULT 'DRAFT' COMMENT 'DRAFT/ON/OFF',
  `create_time` datetime NOT NULL DEFAULT CURRENT_TIMESTAMP,
  `update_time` datetime NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (`id`),
  CONSTRAINT `chk_stock` CHECK (`stock` >= 0 AND `stock` <= `total_supply`)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS `trade_order` (
  `id` bigint NOT NULL COMMENT '订单号，落库前生成',
  `user_id` bigint NOT NULL,
  `collection_id` bigint NOT NULL,
  `qty` int NOT NULL,
  `amount` bigint NOT NULL COMMENT '价格快照，单位：分',
  `status` varchar(16) NOT NULL COMMENT 'WAIT_PAY/PAID/CLOSED/FAILED',
  `close_type` varchar(16) DEFAULT NULL COMMENT 'USER_CANCEL/TIMEOUT/PAY_CHECK',
  `expire_at` datetime NOT NULL,
  `pay_time` datetime DEFAULT NULL,
  `create_time` datetime NOT NULL DEFAULT CURRENT_TIMESTAMP,
  `update_time` datetime NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (`id`),
  KEY `idx_user_time` (`user_id`, `create_time`),
  KEY `idx_status_expire` (`status`, `expire_at`),
  KEY `idx_collection` (`collection_id`)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS `inventory_flow` (
  `id` bigint NOT NULL AUTO_INCREMENT,
  `collection_id` bigint NOT NULL,
  `order_id` bigint NOT NULL,
  `op_type` varchar(8) NOT NULL COMMENT 'DECREASE/INCREASE',
  `qty` int NOT NULL,
  `create_time` datetime NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_order_op` (`order_id`, `op_type`),
  KEY `idx_collection_op` (`collection_id`, `op_type`)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS `pay_order` (
  `id` bigint NOT NULL AUTO_INCREMENT,
  `order_id` bigint NOT NULL,
  `channel_trade_no` varchar(64) NOT NULL,
  `amount` bigint NOT NULL,
  `status` varchar(16) NOT NULL COMMENT 'PAID/REFUNDED',
  `create_time` datetime NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_trade_no` (`channel_trade_no`),
  KEY `idx_order` (`order_id`)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS `check_record` (
  `id` bigint NOT NULL AUTO_INCREMENT,
  `collection_id` bigint NOT NULL,
  `order_id` bigint NOT NULL DEFAULT 0,
  `diff_type` varchar(16) NOT NULL COMMENT 'REDIS_ONLY/DB_ONLY/RESTORE_MISSING/TOTAL_MISMATCH/PENDING_VERIFY/DLQ',
  `status` varchar(8) NOT NULL COMMENT 'OPEN/FIXED/MANUAL',
  `detail` varchar(512) DEFAULT NULL,
  `create_time` datetime NOT NULL DEFAULT CURRENT_TIMESTAMP,
  `update_time` datetime NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_order_diff` (`order_id`, `diff_type`),
  KEY `idx_collection_status` (`collection_id`, `status`)
) ENGINE=InnoDB;

INSERT IGNORE INTO `user` (`id`, `phone`, `nick_name`, `role`) VALUES (1, '13800000000', 'admin', 'ADMIN');

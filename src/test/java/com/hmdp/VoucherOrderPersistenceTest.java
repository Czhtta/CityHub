package com.hmdp;

import com.baomidou.mybatisplus.core.MybatisConfiguration;
import com.baomidou.mybatisplus.extension.spring.MybatisSqlSessionFactoryBean;
import com.hmdp.listener.SeckillVoucherListener;
import com.hmdp.service.ISeckillVoucherService;
import com.hmdp.service.IVoucherOrderService;
import com.hmdp.service.impl.SeckillVoucherServiceImpl;
import com.hmdp.service.impl.VoucherOrderServiceImpl;
import com.hmdp.service.impl.OrderRequestService;
import com.hmdp.mapper.OrderRequestMapper;
import com.hmdp.utils.UserHolder;
import com.hmdp.dto.UserDTO;
import com.hmdp.dto.OrderResultDTO;
import com.hmdp.utils.RedisIdWorker;
import com.hmdp.utils.SeckillStockCache;
import org.apache.ibatis.session.SqlSessionFactory;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mybatis.spring.annotation.MapperScan;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.io.ClassPathResource;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.test.context.junit.jupiter.SpringJUnitConfig;
import org.springframework.transaction.annotation.EnableTransactionManagement;

import javax.sql.DataSource;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.mock;

/** Uses disposable local MySQL; the cross-store test additionally requires an explicit local Redis port. */
@SpringJUnitConfig(VoucherOrderPersistenceTest.Config.class)
@EnabledIfEnvironmentVariable(named = "CITYHUB_TEST_DB_URL", matches = ".+")
class VoucherOrderPersistenceTest {

    @Autowired private JdbcTemplate jdbc;
    @Autowired private IVoucherOrderService orders;
    @Autowired private SeckillVoucherListener listener;
    @Autowired private OrderRequestService requests;
    @Autowired private OrderRequestMapper requestMapper;

    @BeforeEach
    void resetTables() throws Exception {
        String schema = resource("db/hmdp.sql");
        for (String table : List.of("tb_voucher_order", "tb_seckill_voucher", "tb_order_request")) {
            jdbc.execute("DROP TABLE IF EXISTS `" + table + "`");
            var create = Pattern.compile("CREATE TABLE `" + table + "`\\s*\\(.*?;", Pattern.DOTALL)
                    .matcher(schema);
            assertTrue(create.find(), "Missing production schema: " + table);
            jdbc.execute(create.group());
        }
        jdbc.update("INSERT INTO tb_seckill_voucher(voucher_id, stock, begin_time, end_time) "
                + "VALUES (10, 2, NOW(), DATE_ADD(NOW(), INTERVAL 1 HOUR))");
    }

    @Test
    void duplicateDeliveryDoesNotDeductAgainAndConflictingIdentityIsRejected() {
        listener.onMessage(message(100, 1));
        listener.onMessage(message(100, 1));
        assertThrows(IllegalStateException.class, () -> listener.onMessage(message(100, 2)));
        assertEquals(1, countOrders());
        assertEquals(1, stock());
    }

    @Test
    void zeroStockPersistsRejectionAndReleaseWithoutAnOrder() {
        jdbc.update("UPDATE tb_seckill_voucher SET stock = 0 WHERE voucher_id = 10");
        orders.createVoucherOrder(100L, 1L, 10L);
        assertRejected(100);
        jdbc.update("UPDATE tb_seckill_voucher SET stock = 2 WHERE voucher_id = 10");
        orders.createVoucherOrder(100L, 1L, 10L);
        assertRejected(100);
        jdbc.update("UPDATE tb_seckill_voucher SET stock = 0 WHERE voucher_id = 10");
        assertEquals(0, countOrders());
        assertEquals(0, stock());
    }

    @Test
    void databaseFailureAfterOrderInsertRollsBackBothWrites() {
        jdbc.execute("CREATE TRIGGER fail_stock_update BEFORE UPDATE ON tb_seckill_voucher "
                + "FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'injected stock failure'");
        assertThrows(DataAccessException.class, () -> orders.createVoucherOrder(100L, 1L, 10L));
        assertEquals(0, countOrders());
        assertEquals(2, stock());
        assertEquals(0, jdbc.queryForObject("SELECT COUNT(*) FROM tb_order_request", Integer.class));
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 2, 3, 5, 6})
    void nonCanceledOrderKeepsPurchaseEligibilityOccupied(int status) {
        orders.createVoucherOrder(100L, 1L, 10L);
        jdbc.update("UPDATE tb_voucher_order SET status = ? WHERE id = 100", status);
        listener.onMessage(message(101, 1));
        assertRejected(101);
        assertEquals(1, countOrders());
        assertEquals(1, stock());
    }

    @Test
    void canceledOrderAllowsAnotherPurchaseButOldMessageCannotReopenIt() {
        orders.createVoucherOrder(100L, 1L, 10L);
        jdbc.update("UPDATE tb_voucher_order SET status = 4 WHERE id = 100");
        jdbc.update("UPDATE tb_seckill_voucher SET stock = stock + 1 WHERE voucher_id = 10");
        listener.onMessage(message(101, 1));
        listener.onMessage(message(100, 1));
        assertEquals(2, countOrders());
        assertEquals(1, stock());
        assertEquals(4, jdbc.queryForObject("SELECT status FROM tb_voucher_order WHERE id = 100", Integer.class));
    }

    @Test
    void concurrentDuplicateDeliveryCreatesOnlyOneOrder() throws Exception {
        runConcurrently(() -> { listener.onMessage(message(100, 1)); return true; });
        assertEquals(1, countOrders());
        assertEquals(1, stock());
    }

    @Test
    void concurrentBuyersCannotOversellLastItem() throws Exception {
        jdbc.update("UPDATE tb_seckill_voucher SET stock = 1 WHERE voucher_id = 10");
        var sequence = new java.util.concurrent.atomic.AtomicLong(100);
        List<Boolean> results = runConcurrently(() -> {
            long id = sequence.incrementAndGet();
            orders.createVoucherOrder(id, id, 10L);
            return "CREATED".equals(jdbc.queryForObject("SELECT state FROM tb_order_request WHERE order_id = ?", String.class, id));
        });
        assertEquals(1, results.stream().filter(Boolean::booleanValue).count());
        assertEquals(1, countOrders());
        assertEquals(0, stock());
    }

    @Test
    void migrationRejectsExistingDuplicatesWithoutChangingHistoricalRows() throws Exception {
        removeActiveConstraint();
        jdbc.update("INSERT INTO tb_voucher_order(id, user_id, voucher_id) VALUES (100, 1, 10), (101, 1, 10)");
        assertThrows(DataAccessException.class, () -> jdbc.execute(migrationAlter()));
        assertEquals(2, countOrders());
        assertEquals(0, jdbc.queryForObject("SELECT COUNT(*) FROM information_schema.columns "
                + "WHERE table_schema = DATABASE() AND table_name = 'tb_voucher_order' "
                + "AND column_name = 'active_order_marker'", Integer.class));
        assertEquals(0, jdbc.queryForObject("SELECT COUNT(*) FROM information_schema.statistics "
                + "WHERE table_schema = DATABASE() AND table_name = 'tb_voucher_order' "
                + "AND index_name = 'uk_voucher_order_active'", Integer.class));
    }

    @Test
    void migrationPreservesCanceledHistoryAndEnforcesActiveUniqueness() throws Exception {
        removeActiveConstraint();
        jdbc.update("INSERT INTO tb_voucher_order(id, user_id, voucher_id, status) "
                + "VALUES (100, 1, 10, 4), (101, 1, 10, 4), (102, 1, 10, 1)");
        jdbc.execute(migrationAlter());
        assertEquals(3, countOrders());
        orders.createVoucherOrder(103L, 1L, 10L);
        assertRejected(103);
        assertEquals(2, stock());
    }

    @Test
    void terminalWriteFailureRollsBackOrderAndStock() {
        jdbc.execute("CREATE TRIGGER fail_request_update BEFORE UPDATE ON tb_order_request "
                + "FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'injected terminal failure'");
        assertThrows(DataAccessException.class, () -> orders.createVoucherOrder(100L, 1L, 10L));
        assertEquals(0, countOrders());
        assertEquals(2, stock());
        assertEquals(0, jdbc.queryForObject("SELECT COUNT(*) FROM tb_order_request", Integer.class));
    }

    @Test
    void concurrentRequestsForSameBuyerPersistOneSuccessAndThreeRejections() throws Exception {
        var sequence = new java.util.concurrent.atomic.AtomicLong(100);
        runConcurrently(() -> { orders.createVoucherOrder(sequence.incrementAndGet(), 1L, 10L); return true; });
        assertEquals(1, countOrders());
        assertEquals(1, stock());
        assertEquals(3, jdbc.queryForObject("SELECT COUNT(*) FROM tb_order_request WHERE state = 'REJECTED' AND release_pending = 1", Integer.class));
    }

    @Test
    void preReservationRejectionIsDurableAndLateCreationCannotReviveIt() {
        requests.rejectBeforeReservation(100L, 1L, 10L, -2L);
        orders.createVoucherOrder(100L, 1L, 10L);
        assertEquals(0, countOrders());
        assertEquals(2, stock());
        assertEquals(0, jdbc.queryForObject("SELECT release_pending FROM tb_order_request WHERE order_id = 100", Integer.class));
        UserDTO user = new UserDTO(); user.setId(1L); UserHolder.saveUser(user);
        try {
            assertEquals("REJECTED", ((OrderResultDTO) orders.queryOrderResult(100L).getData()).state());
        } finally { UserHolder.removeUser(); }
    }

    @Test
    void closeCommitsDatabaseAndDurableReleaseWithoutRedis() {
        orders.createVoucherOrder(100L, 1L, 10L);
        assertFalse(orders.closeTimeoutOrder(100L));
        jdbc.update("UPDATE tb_voucher_order SET create_time = DATE_SUB(NOW(), INTERVAL 2 MINUTE) WHERE id = 100");
        assertTrue(orders.closeTimeoutOrder(100L));
        assertFalse(orders.closeTimeoutOrder(100L));
        assertEquals(2, stock());
        assertEquals(4, jdbc.queryForObject("SELECT status FROM tb_voucher_order WHERE id = 100", Integer.class));
        assertEquals(1, jdbc.queryForObject("SELECT release_pending FROM tb_order_request WHERE order_id = 100", Integer.class));
        listener.onMessage(message(100, 1));
        assertEquals(2, stock());
    }

    @Test
    void failedReleaseSchedulingRollsBackCloseAndDatabaseRestoration() {
        orders.createVoucherOrder(100L, 1L, 10L);
        jdbc.update("UPDATE tb_voucher_order SET create_time = DATE_SUB(NOW(), INTERVAL 2 MINUTE) WHERE id = 100");
        jdbc.execute("CREATE TRIGGER fail_release_schedule BEFORE UPDATE ON tb_order_request "
                + "FOR EACH ROW BEGIN IF NEW.release_pending = 1 THEN "
                + "SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'injected outbox failure'; END IF; END");
        assertThrows(DataAccessException.class, () -> orders.closeTimeoutOrder(100L));
        assertEquals(1, stock());
        assertEquals(1, jdbc.queryForObject("SELECT status FROM tb_voucher_order WHERE id = 100", Integer.class));
        assertEquals(0, jdbc.queryForObject("SELECT release_pending FROM tb_order_request WHERE order_id = 100", Integer.class));
    }

    @Test
    void paidOrderCannotBeClosedOrScheduleRelease() {
        orders.createVoucherOrder(100L, 1L, 10L);
        jdbc.update("UPDATE tb_voucher_order SET status = 2, create_time = DATE_SUB(NOW(), INTERVAL 2 MINUTE) WHERE id = 100");
        assertFalse(orders.closeTimeoutOrder(100L));
        assertEquals(1, stock());
        assertEquals(0, jdbc.queryForObject("SELECT release_pending FROM tb_order_request WHERE order_id = 100", Integer.class));
    }

    @Test
    void earlyCloseOfLegacyOrderBackfillsSuccessInsteadOfLeavingProcessing() {
        jdbc.update("INSERT INTO tb_voucher_order(id, user_id, voucher_id) VALUES (100, 1, 10)");
        assertFalse(orders.closeTimeoutOrder(100L));
        assertEquals("CREATED", jdbc.queryForObject("SELECT state FROM tb_order_request WHERE order_id = 100", String.class));
        assertEquals(0, jdbc.queryForObject("SELECT release_pending FROM tb_order_request WHERE order_id = 100", Integer.class));
    }

    @Test
    void resultTableMigrationDoesNotModifyExistingOrders() throws Exception {
        jdbc.update("INSERT INTO tb_voucher_order(id, user_id, voucher_id) VALUES (100, 1, 10)");
        jdbc.execute("DROP TABLE tb_order_request");
        jdbc.execute(resource("db/migrations/V2__order_request_result.sql"));
        assertEquals(1, countOrders());
        assertEquals(2, stock());
        assertEquals(0, jdbc.queryForObject("SELECT COUNT(*) FROM tb_order_request", Integer.class));
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "CITYHUB_TEST_REDIS_PORT", matches = "[0-9]+")
    void durableReleaseSurvivesLostCompletionAndRepurchase() {
        int port = Integer.parseInt(System.getenv("CITYHUB_TEST_REDIS_PORT"));
        assertTrue(port >= 1024 && port <= 65535);
        var connection = new org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory(
                new org.springframework.data.redis.connection.RedisStandaloneConfiguration("127.0.0.1", port));
        connection.afterPropertiesSet();
        StringRedisTemplate redis = new StringRedisTemplate(connection);
        long voucher = java.util.concurrent.ThreadLocalRandom.current().nextLong(1L << 54, Long.MAX_VALUE - 2);
        long first = voucher + 1, second = voucher + 2;
        String stockKey = "seckill:stock:" + voucher;
        var reserve = new org.springframework.data.redis.core.script.DefaultRedisScript<Long>();
        reserve.setLocation(new ClassPathResource("seckill.lua")); reserve.setResultType(Long.class);
        try {
            jdbc.update("INSERT INTO tb_seckill_voucher(voucher_id, stock, begin_time, end_time) VALUES (?, 2, NOW(), NOW())", voucher);
            redis.opsForValue().set(stockKey, "2");
            assertEquals(0L, redis.execute(reserve, List.of(), Long.toString(voucher), "1", Long.toString(first), "reserve"));
            orders.createVoucherOrder(first, 1L, voucher);
            jdbc.update("UPDATE tb_voucher_order SET create_time = DATE_SUB(NOW(), INTERVAL 2 MINUTE) WHERE id = ?", first);
            assertTrue(orders.closeTimeoutOrder(first));
            assertEquals("1", redis.opsForValue().get(stockKey));
            // Redis 已执行，模拟完成回写失败；随后换一个 worker 继续处理持久化待办。
            jdbc.execute("CREATE TRIGGER fail_release_ack BEFORE UPDATE ON tb_order_request "
                    + "FOR EACH ROW BEGIN IF OLD.release_pending = 1 AND NEW.release_pending = 0 THEN "
                    + "SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'injected ack failure'; END IF; END");
            new com.hmdp.job.ReservationReleaseTask(requestMapper, redis, mock(SeckillStockCache.class)).releaseReservations();
            assertEquals("2", redis.opsForValue().get(stockKey));
            assertEquals(1, jdbc.queryForObject("SELECT release_pending FROM tb_order_request WHERE order_id = ?", Integer.class, first));
            assertEquals(0L, redis.execute(reserve, List.of(), Long.toString(voucher), "1", Long.toString(second), "reserve"));
            orders.createVoucherOrder(second, 1L, voucher);
            jdbc.execute("DROP TRIGGER fail_release_ack");
            jdbc.update("UPDATE tb_order_request SET next_attempt_time = NOW() WHERE order_id = ?", first);
            new com.hmdp.job.ReservationReleaseTask(requestMapper, redis, mock(SeckillStockCache.class)).releaseReservations();
            assertEquals(0, jdbc.queryForObject("SELECT release_pending FROM tb_order_request WHERE order_id = ?", Integer.class, first));
            assertEquals("1", redis.opsForValue().get(stockKey));
            assertEquals(Long.toString(second), redis.opsForHash().get("seckill:reservation:" + voucher, "1"));
            assertEquals(1, jdbc.queryForObject("SELECT stock FROM tb_seckill_voucher WHERE voucher_id = ?", Integer.class, voucher));
        } finally {
            redis.delete(List.of(stockKey, "seckill:order:" + voucher, "seckill:reservation:" + voucher,
                    "seckill:transaction:" + first, "seckill:transaction:" + second,
                    "seckill:released:" + first, "seckill:released:" + second));
            connection.destroy();
        }
    }

    @Test
    void concurrentCloseCannotRestoreDatabaseStockTwice() throws Exception {
        orders.createVoucherOrder(100L, 1L, 10L);
        jdbc.update("UPDATE tb_voucher_order SET create_time = DATE_SUB(NOW(), INTERVAL 2 MINUTE) WHERE id = 100");
        List<Boolean> closed = runConcurrently(() -> orders.closeTimeoutOrder(100L));
        assertEquals(1, closed.stream().filter(Boolean::booleanValue).count());
        assertEquals(2, stock());
        assertEquals(1, jdbc.queryForObject("SELECT release_pending FROM tb_order_request WHERE order_id = 100", Integer.class));
    }

    private void assertRejected(long orderId) {
        assertEquals("REJECTED", jdbc.queryForObject("SELECT state FROM tb_order_request WHERE order_id = ?", String.class, orderId));
        assertEquals(1, jdbc.queryForObject("SELECT release_pending FROM tb_order_request WHERE order_id = ?", Integer.class, orderId));
    }

    private void removeActiveConstraint() {
        jdbc.execute("ALTER TABLE tb_voucher_order DROP INDEX uk_voucher_order_active, DROP COLUMN active_order_marker");
    }

    private String migrationAlter() throws Exception {
        String migration = resource("db/migrations/V1__active_order_uniqueness.sql");
        return migration.substring(migration.indexOf("ALTER TABLE"));
    }

    private static String resource(String path) throws Exception {
        try (var input = new ClassPathResource(path).getInputStream()) {
            return new String(input.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    private int countOrders() {
        return jdbc.queryForObject("SELECT COUNT(*) FROM tb_voucher_order", Integer.class);
    }

    private int stock() {
        return jdbc.queryForObject("SELECT stock FROM tb_seckill_voucher WHERE voucher_id = 10", Integer.class);
    }

    private static String message(long orderId, long userId) {
        return "{\"id\":" + orderId + ",\"userId\":" + userId + ",\"voucherId\":10}";
    }

    private List<Boolean> runConcurrently(Callable<Boolean> operation) throws Exception {
        var executor = Executors.newFixedThreadPool(4);
        var ready = new CountDownLatch(4);
        var start = new CountDownLatch(1);
        var futures = new ArrayList<java.util.concurrent.Future<Boolean>>();
        try {
            for (int i = 0; i < 4; i++) {
                futures.add(executor.submit(() -> {
                    ready.countDown();
                    if (!start.await(10, TimeUnit.SECONDS)) throw new IllegalStateException("start timed out");
                    return operation.call();
                }));
            }
            assertTrue(ready.await(10, TimeUnit.SECONDS));
            start.countDown();
            var results = new ArrayList<Boolean>();
            for (var future : futures) results.add(future.get(20, TimeUnit.SECONDS));
            return results;
        } finally {
            executor.shutdownNow();
        }
    }

    @Configuration
    @EnableTransactionManagement
    @MapperScan("com.hmdp.mapper")
    static class Config {
        @Bean DataSource dataSource() {
            String url = System.getenv("CITYHUB_TEST_DB_URL");
            if (!url.matches("jdbc:mysql://(127\\.0\\.0\\.1|localhost):[0-9]+/cityhub_test_[a-z0-9_]+(\\?.*)?")) {
                throw new IllegalArgumentException("Use a disposable local cityhub_test_* database");
            }
            return new DriverManagerDataSource(url, "root", System.getenv("CITYHUB_TEST_DB_PASSWORD"));
        }
        @Bean SqlSessionFactory sqlSessionFactory(DataSource dataSource) throws Exception {
            var factory = new MybatisSqlSessionFactoryBean();
            factory.setDataSource(dataSource);
            var config = new MybatisConfiguration();
            config.setMapUnderscoreToCamelCase(true);
            factory.setConfiguration(config);
            return factory.getObject();
        }
        @Bean DataSourceTransactionManager transactionManager(DataSource dataSource) {
            return new DataSourceTransactionManager(dataSource);
        }
        @Bean JdbcTemplate jdbcTemplate(DataSource dataSource) { return new JdbcTemplate(dataSource); }
        @Bean OrderRequestService orderRequests(OrderRequestMapper mapper) { return new OrderRequestService(mapper); }
        @Bean IVoucherOrderService voucherOrders() { return new VoucherOrderServiceImpl(); }
        @Bean ISeckillVoucherService vouchers() { return new SeckillVoucherServiceImpl(); }
        @Bean SeckillVoucherListener listener(IVoucherOrderService orders) { return new SeckillVoucherListener(orders); }
        @Bean RocketMQTemplate rocketMQTemplate() { return mock(RocketMQTemplate.class); }
        @Bean RedisIdWorker redisIdWorker() { return mock(RedisIdWorker.class); }
        @Bean StringRedisTemplate stringRedisTemplate() { return mock(StringRedisTemplate.class); }
        @Bean SeckillStockCache seckillStockCache() { return mock(SeckillStockCache.class); }
    }
}

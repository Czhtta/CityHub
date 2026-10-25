package com.hmdp;

import com.hmdp.utils.RedisConstants;
import com.hmdp.listener.SeckillTransactionListener;
import com.hmdp.service.impl.VoucherOrderServiceImpl;
import com.hmdp.utils.SeckillStockCache;
import org.apache.rocketmq.spring.core.RocketMQLocalTransactionState;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.core.io.ClassPathResource;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceClientConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.test.util.ReflectionTestUtils;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

/** Runs production Lua against an explicitly selected local Redis, using only unique test keys. */
@EnabledIfEnvironmentVariable(named = "CITYHUB_TEST_REDIS_PORT", matches = "[0-9]+")
class SeckillReservationScriptTest {
    private static final String USER = "1";
    private String orderA;
    private String orderB;
    private static final DefaultRedisScript<Long> RESERVE = script("seckill.lua");
    private static final DefaultRedisScript<Long> RELEASE = script("restore.lua");
    private static LettuceConnectionFactory connection;
    private static StringRedisTemplate redis;
    private String voucherId;
    private String stockKey;
    private String usersKey;
    private String ownersKey;

    @BeforeAll
    static void connect() {
        int port = Integer.parseInt(System.getenv("CITYHUB_TEST_REDIS_PORT"));
        assertTrue(port >= 1024 && port <= 65535, "Select an explicit local test Redis port");
        connection = new LettuceConnectionFactory(new RedisStandaloneConfiguration("127.0.0.1", port),
                LettuceClientConfiguration.builder().commandTimeout(Duration.ofSeconds(2))
                        .shutdownTimeout(Duration.ZERO).build());
        connection.afterPropertiesSet();
        redis = new StringRedisTemplate(connection);
    }

    @BeforeEach
    void seedStock() {
        long firstOrderId = ThreadLocalRandom.current().nextLong(1L << 54, Long.MAX_VALUE - 1);
        orderA = Long.toString(firstOrderId);
        orderB = Long.toString(firstOrderId + 1);
        voucherId = Long.toString(ThreadLocalRandom.current().nextLong(1, Long.MAX_VALUE));
        stockKey = RedisConstants.SECKILL_STOCK_KEY + voucherId;
        usersKey = RedisConstants.SECKILL_ORDER_KEY + voucherId;
        ownersKey = RedisConstants.SECKILL_RESERVATION_KEY + voucherId;
        redis.opsForValue().set(stockKey, "2");
    }

    @AfterEach
    void cleanKeys() {
        redis.delete(List.of(stockKey, usersKey, ownersKey,
                RedisConstants.SECKILL_TRANSACTION_KEY + orderA, RedisConstants.SECKILL_TRANSACTION_KEY + orderB,
                "seckill:released:" + orderA, "seckill:released:" + orderB));
    }

    @AfterAll
    static void disconnect() {
        if (connection != null) {
            connection.destroy();
        }
    }

    @Test
    void reservationRecordsExactOrderAndRejectsAnotherOrderForTheSameUser() {
        assertEquals(0L, reserve(orderA));
        assertEquals(2L, reserve(orderB));
        assertReservedBy(orderA, "1");
    }

    @Test
    void lateReleaseCannotAffectANewReservationForTheSameUser() {
        assertEquals(0L, reserve(orderA));
        assertEquals(2L, release(orderA));
        assertEquals(-1L, release(orderA));
        assertEquals("2", redis.opsForValue().get(stockKey));
        assertEquals(0L, reserve(orderB));

        assertEquals(-1L, release(orderA));
        assertReservedBy(orderB, "1");

        assertEquals(2L, release(orderB));
        assertEquals(-1L, release(orderB));
        assertEquals("2", redis.opsForValue().get(stockKey));
        assertFalse(redis.hasKey(usersKey));
        assertFalse(redis.hasKey(ownersKey));
    }

    @Test
    void legacyUserWithoutOwnershipCannotBeReleasedOrOverwritten() {
        redis.opsForSet().add(usersKey, USER);

        assertEquals(-2L, release(orderA));
        assertEquals(2L, reserve(orderB));
        assertEquals("2", redis.opsForValue().get(stockKey));
        assertTrue(redis.opsForSet().isMember(usersKey, USER));
        assertFalse(redis.hasKey(ownersKey));
    }

    @Test
    void missingStockCannotBeRecreatedByRelease() {
        assertEquals(0L, reserve(orderA));
        redis.delete(stockKey);

        assertEquals(-3L, release(orderA));
        assertReservedBy(orderA, null);
    }

    @ParameterizedTest
    @ValueSource(strings = {"-2", "not-an-integer"})
    void invalidStockCannotBeChangedByRelease(String stock) {
        assertEquals(0L, reserve(orderA));
        redis.opsForValue().set(stockKey, stock);

        assertEquals(-3L, release(orderA));
        assertReservedBy(orderA, stock);
    }

    @ParameterizedTest
    @ValueSource(strings = {"1.5", "9223372036854775807"})
    void invalidOrOverflowingStockDoesNotRemoveReservation(String stock) {
        assertEquals(0L, reserve(orderA));
        redis.opsForValue().set(stockKey, stock);

        assertThrows(DataAccessException.class, () -> release(orderA));
        assertReservedBy(orderA, stock);
    }

    @Test
    void invalidOwnershipKeyTypeFailsBeforeDeductingStock() {
        redis.opsForValue().set(ownersKey, "wrong-type");

        assertThrows(DataAccessException.class, () -> reserve(orderA));
        assertEquals("2", redis.opsForValue().get(stockKey));
        assertFalse(redis.hasKey(usersKey));
        assertEquals("wrong-type", redis.opsForValue().get(ownersKey));
    }

    @Test
    void soldOutOrMissingVoucherDoesNotCreateAReservation() {
        redis.opsForValue().set(stockKey, "0");
        assertEquals(1L, reserve(orderA));
        redis.delete(stockKey);
        assertEquals(1L, reserve(orderA));
        assertEquals(-1L, reserve(orderB));
        assertFalse(redis.hasKey(usersKey));
        assertFalse(redis.hasKey(ownersKey));
    }

    @Test
    void repeatedExecutionAndChecksKeepTheOriginalResultAfterReleaseAndRebuy() {
        assertEquals(0L, reserve(orderA));
        assertEquals(0L, reserve(orderA));
        assertEquals(0L, check(orderA));
        assertReservedBy(orderA, "1");
        assertEquals(2L, release(orderA));
        assertEquals(0L, check(orderA));
        assertEquals(0L, reserve(orderA));
        assertEquals("2", redis.opsForValue().get(stockKey));
        assertFalse(redis.hasKey(usersKey));
        assertEquals(0L, reserve(orderB));

        assertEquals(0L, check(orderA));
        assertReservedBy(orderB, "1");
    }

    @Test
    void checkBeforeLocalExecutionSealsTheRequestWithoutDeductingStock() {
        assertEquals(-2L, check(orderA));
        assertEquals(-2L, reserve(orderA));
        assertEquals(-2L, check(orderA));
        assertEquals("2", redis.opsForValue().get(stockKey));
        assertFalse(redis.hasKey(usersKey));
        assertFalse(redis.hasKey(ownersKey));
    }

    @Test
    void rejectedOrderCannotBecomeAcceptedAfterAnotherOrderReleasesStock() {
        assertEquals(0L, reserve(orderA));
        assertEquals(2L, reserve(orderB));
        assertEquals(2L, release(orderA));

        assertEquals(2L, check(orderB));
        assertEquals(2L, reserve(orderB));
        assertEquals("2", redis.opsForValue().get(stockKey));
        assertFalse(redis.hasKey(usersKey));
    }

    @Test
    void orderIdentityCannotBeReusedForAnotherUserOrVoucher() {
        assertEquals(0L, reserve(orderA));

        assertThrows(DataAccessException.class, () -> redis.execute(RESERVE, List.of(), voucherId, "2", orderA));
        assertThrows(DataAccessException.class, () -> redis.execute(RESERVE, List.of(), "1", USER, orderA, "check"));
        assertReservedBy(orderA, "1");
    }

    @Test
    void corruptTransactionResultFailsBeforeChangingStock() {
        redis.opsForValue().set(RedisConstants.SECKILL_TRANSACTION_KEY + orderA, "corrupt");

        assertThrows(DataAccessException.class, () -> reserve(orderA));
        assertThrows(DataAccessException.class, () -> check(orderA));
        assertEquals("2", redis.opsForValue().get(stockKey));
        assertFalse(redis.hasKey(usersKey));
    }

    @Test
    void lostRedisReplyIsResolvedByANewListenerFromTheStoredResult() {
        StringRedisTemplate lostReply = spy(redis);
        doAnswer(invocation -> {
            assertEquals(0L, reserve(orderA));
            throw new RedisConnectionFailureException("reply lost after Lua completed");
        }).when(lostReply).execute(any(RedisScript.class), eq(List.of()), eq(voucherId), eq(USER), eq(orderA), eq("reserve"));
        String json = "{\"id\":\"" + orderA + "\",\"userId\":1,\"voucherId\":\"" + voucherId + "\"}";
        var message = MessageBuilder.withPayload(json.getBytes(StandardCharsets.UTF_8)).build();

        assertEquals(RocketMQLocalTransactionState.UNKNOWN,
                listener(lostReply).executeLocalTransaction(message, null));
        assertEquals(RocketMQLocalTransactionState.COMMIT, listener(redis).checkLocalTransaction(message));
        assertReservedBy(orderA, "1");
    }

    private SeckillTransactionListener listener(StringRedisTemplate template) {
        VoucherOrderServiceImpl orders = new VoucherOrderServiceImpl();
        ReflectionTestUtils.setField(orders, "stringRedisTemplate", template);
        ReflectionTestUtils.setField(orders, "seckillStockCache", mock(SeckillStockCache.class));
        ReflectionTestUtils.setField(orders, "requestService", mock(com.hmdp.service.impl.OrderRequestService.class));
        return new SeckillTransactionListener(orders);
    }

    private Long check(String orderId) {
        return redis.execute(RESERVE, List.of(), voucherId, USER, orderId, "check");
    }

    private Long reserve(String orderId) {
        return redis.execute(RESERVE, List.of(), voucherId, USER, orderId);
    }

    private Long release(String orderId) {
        return redis.execute(RELEASE, List.of(), USER, voucherId, orderId);
    }

    private void assertReservedBy(String orderId, String stock) {
        assertEquals(stock, redis.opsForValue().get(stockKey));
        assertTrue(redis.opsForSet().isMember(usersKey, USER));
        assertEquals(orderId, redis.opsForHash().get(ownersKey, USER));
    }

    private static DefaultRedisScript<Long> script(String resource) {
        DefaultRedisScript<Long> script = new DefaultRedisScript<>();
        script.setLocation(new ClassPathResource(resource));
        script.setResultType(Long.class);
        return script;
    }
}

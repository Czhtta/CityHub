package com.hmdp;

import com.hmdp.utils.RedisConstants;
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

import java.time.Duration;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;

import static org.junit.jupiter.api.Assertions.*;

/** Runs production Lua against an explicitly selected local Redis, using only unique test keys. */
@EnabledIfEnvironmentVariable(named = "CITYHUB_TEST_REDIS_PORT", matches = "[0-9]+")
class SeckillReservationScriptTest {
    private static final String USER = "1";
    private static final String ORDER_A = "9007199254740992";
    private static final String ORDER_B = "9007199254740993";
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
        voucherId = Long.toString(ThreadLocalRandom.current().nextLong(1, Long.MAX_VALUE));
        stockKey = RedisConstants.SECKILL_STOCK_KEY + voucherId;
        usersKey = RedisConstants.SECKILL_ORDER_KEY + voucherId;
        ownersKey = RedisConstants.SECKILL_RESERVATION_KEY + voucherId;
        redis.opsForValue().set(stockKey, "2");
    }

    @AfterEach
    void cleanKeys() {
        redis.delete(List.of(stockKey, usersKey, ownersKey));
    }

    @AfterAll
    static void disconnect() {
        if (connection != null) {
            connection.destroy();
        }
    }

    @Test
    void reservationRecordsExactOrderAndRejectsAnotherOrderForTheSameUser() {
        assertEquals(0L, reserve(ORDER_A));
        assertEquals(2L, reserve(ORDER_B));
        assertReservedBy(ORDER_A, "1");
    }

    @Test
    void lateReleaseCannotAffectANewReservationForTheSameUser() {
        assertEquals(0L, reserve(ORDER_A));
        assertEquals(2L, release(ORDER_A));
        assertEquals(-1L, release(ORDER_A));
        assertEquals("2", redis.opsForValue().get(stockKey));
        assertEquals(0L, reserve(ORDER_B));

        assertEquals(-2L, release(ORDER_A));
        assertReservedBy(ORDER_B, "1");

        assertEquals(2L, release(ORDER_B));
        assertEquals(-1L, release(ORDER_B));
        assertEquals("2", redis.opsForValue().get(stockKey));
        assertFalse(redis.hasKey(usersKey));
        assertFalse(redis.hasKey(ownersKey));
    }

    @Test
    void legacyUserWithoutOwnershipCannotBeReleasedOrOverwritten() {
        redis.opsForSet().add(usersKey, USER);

        assertEquals(-2L, release(ORDER_A));
        assertEquals(2L, reserve(ORDER_B));
        assertEquals("2", redis.opsForValue().get(stockKey));
        assertTrue(redis.opsForSet().isMember(usersKey, USER));
        assertFalse(redis.hasKey(ownersKey));
    }

    @Test
    void missingStockCannotBeRecreatedByRelease() {
        assertEquals(0L, reserve(ORDER_A));
        redis.delete(stockKey);

        assertEquals(-3L, release(ORDER_A));
        assertReservedBy(ORDER_A, null);
    }

    @ParameterizedTest
    @ValueSource(strings = {"-2", "not-an-integer"})
    void invalidStockCannotBeChangedByRelease(String stock) {
        assertEquals(0L, reserve(ORDER_A));
        redis.opsForValue().set(stockKey, stock);

        assertEquals(-3L, release(ORDER_A));
        assertReservedBy(ORDER_A, stock);
    }

    @ParameterizedTest
    @ValueSource(strings = {"1.5", "9223372036854775807"})
    void invalidOrOverflowingStockDoesNotRemoveReservation(String stock) {
        assertEquals(0L, reserve(ORDER_A));
        redis.opsForValue().set(stockKey, stock);

        assertThrows(DataAccessException.class, () -> release(ORDER_A));
        assertReservedBy(ORDER_A, stock);
    }

    @Test
    void invalidOwnershipKeyTypeFailsBeforeDeductingStock() {
        redis.opsForValue().set(ownersKey, "wrong-type");

        assertThrows(DataAccessException.class, () -> reserve(ORDER_A));
        assertEquals("2", redis.opsForValue().get(stockKey));
        assertFalse(redis.hasKey(usersKey));
        assertEquals("wrong-type", redis.opsForValue().get(ownersKey));
    }

    @Test
    void soldOutOrMissingVoucherDoesNotCreateAReservation() {
        redis.opsForValue().set(stockKey, "0");
        assertEquals(1L, reserve(ORDER_A));
        redis.delete(stockKey);
        assertEquals(-1L, reserve(ORDER_A));
        assertFalse(redis.hasKey(usersKey));
        assertFalse(redis.hasKey(ownersKey));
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

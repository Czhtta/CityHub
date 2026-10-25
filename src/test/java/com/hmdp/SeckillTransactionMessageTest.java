package com.hmdp;

import com.hmdp.listener.SeckillTransactionListener;
import com.hmdp.service.IVoucherOrderService;
import com.hmdp.service.impl.VoucherOrderServiceImpl;
import com.hmdp.utils.RedisConstants;
import com.hmdp.utils.SeckillStockCache;
import org.apache.rocketmq.client.consumer.DefaultMQPushConsumer;
import org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyStatus;
import org.apache.rocketmq.client.consumer.listener.MessageListenerConcurrently;
import org.apache.rocketmq.client.producer.LocalTransactionState;
import org.apache.rocketmq.client.producer.TransactionMQProducer;
import org.apache.rocketmq.common.TopicConfig;
import org.apache.rocketmq.common.consumer.ConsumeFromWhere;
import org.apache.rocketmq.spring.autoconfigure.RocketMQAutoConfiguration;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.core.env.MapPropertySource;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceClientConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.test.util.ReflectionTestUtils;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

/** Real half-message/check delivery; explicit local test services only, no application YAML or MySQL. */
@EnabledIfEnvironmentVariable(named = "CITYHUB_TEST_MQ_NAMESERVER", matches = ".+")
@EnabledIfEnvironmentVariable(named = "CITYHUB_TEST_REDIS_PORT", matches = "[0-9]+")
class SeckillTransactionMessageTest {
    private static final String SUFFIX = UUID.randomUUID().toString().replace("-", "");
    private static final String TOPIC = "cityhub_tx_test_" + SUFFIX;
    private static final long VOUCHER = ThreadLocalRandom.current().nextLong(1L << 54, Long.MAX_VALUE);
    private static final long FIRST_ORDER = ThreadLocalRandom.current().nextLong(1L << 54, Long.MAX_VALUE - 2);
    private static final ConcurrentMap<String, Integer> deliveries = new ConcurrentHashMap<>();
    private static final AtomicInteger checks = new AtomicInteger();
    private static LettuceConnectionFactory connection;
    private static StringRedisTemplate redis;
    private static AnnotationConfigApplicationContext context;
    private static DefaultMQPushConsumer consumer;
    private static RocketMQTemplate mq;

    @BeforeAll
    static void connectIsolatedServices() throws Exception {
        String nameserver = System.getenv("CITYHUB_TEST_MQ_NAMESERVER");
        assertTrue(nameserver.matches("127\\.0\\.0\\.1:[0-9]+"), "Select one explicit loopback NameServer");
        int mqPort = Integer.parseInt(nameserver.substring(nameserver.indexOf(':') + 1));
        int redisPort = Integer.parseInt(System.getenv("CITYHUB_TEST_REDIS_PORT"));
        assertTrue(mqPort >= 1024 && mqPort <= 65535 && redisPort >= 1024 && redisPort <= 65535);
        connection = new LettuceConnectionFactory(new RedisStandaloneConfiguration("127.0.0.1", redisPort),
                LettuceClientConfiguration.builder().commandTimeout(Duration.ofSeconds(2))
                        .shutdownTimeout(Duration.ZERO).build());
        connection.afterPropertiesSet();
        redis = new StringRedisTemplate(connection);
        redis.opsForValue().set(RedisConstants.SECKILL_STOCK_KEY + VOUCHER, "3");

        VoucherOrderServiceImpl realOrders = new VoucherOrderServiceImpl();
        ReflectionTestUtils.setField(realOrders, "stringRedisTemplate", redis);
        ReflectionTestUtils.setField(realOrders, "seckillStockCache", mock(SeckillStockCache.class));
        ReflectionTestUtils.setField(realOrders, "requestService", mock(com.hmdp.service.impl.OrderRequestService.class));
        IVoucherOrderService orders = mock(IVoucherOrderService.class);
        when(orders.reserveVoucher(anyLong(), anyLong(), anyLong(), anyBoolean())).thenAnswer(invocation -> {
            Long orderId = invocation.getArgument(0);
            boolean checkOnly = invocation.getArgument(3);
            if (checkOnly) {
                checks.incrementAndGet();
            } else if (orderId == FIRST_ORDER + 2) {
                throw new RedisConnectionFailureException("failure before Lua execution");
            }
            long result = realOrders.reserveVoucher(orderId, invocation.getArgument(1),
                    invocation.getArgument(2), checkOnly);
            if (!checkOnly && orderId == FIRST_ORDER + 1) {
                throw new RedisConnectionFailureException("reply lost after real Lua reservation");
            }
            return result;
        });

        context = new AnnotationConfigApplicationContext();
        context.getEnvironment().getPropertySources().addFirst(new MapPropertySource("isolated-mq-test", Map.of(
                "rocketmq.name-server", nameserver,
                "rocketmq.producer.group", "cityhub_tx_producer_" + SUFFIX,
                "rocketmq.producer.instance-name", SUFFIX,
                "rocketmq.producer.send-message-timeout", 3000)));
        context.registerBean(IVoucherOrderService.class, () -> orders);
        context.register(SeckillTransactionListener.class, RocketMQAutoConfiguration.class);
        context.refresh();
        mq = context.getBean(RocketMQTemplate.class);
        assertNotNull(((TransactionMQProducer) mq.getProducer()).getTransactionListener(),
                "Spring must register the production transaction listener");
        // The 5.3.1 producer createTopic overload discards attributes; use its existing admin client.
        var admin = mq.getProducer().getDefaultMQProducerImpl().getmQClientFactory().getMQClientAPIImpl();
        String broker = admin.getTopicRouteInfoFromNameServer("TBW102", 3000)
                .getBrokerDatas().get(0).selectBrokerAddr();
        assertTrue(broker.matches("127\\.0\\.0\\.1:[0-9]+"), "Test Broker must also use loopback");
        TopicConfig topic = new TopicConfig(TOPIC, 1, 1);
        topic.setAttributes(Map.of("+message.type", "TRANSACTION"));
        admin.createTopic(broker, "TBW102", topic, 3000);

        consumer = new DefaultMQPushConsumer("cityhub_tx_consumer_" + SUFFIX);
        consumer.setNamesrvAddr(nameserver);
        consumer.setInstanceName("consumer_" + SUFFIX);
        consumer.setPollNameServerInterval(1000);
        consumer.setHeartbeatBrokerInterval(1000);
        consumer.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);
        consumer.setConsumeThreadMin(1);
        consumer.setConsumeThreadMax(1);
        consumer.subscribe(TOPIC, "*");
        consumer.registerMessageListener((MessageListenerConcurrently) (messages, ignored) -> {
            messages.forEach(message -> deliveries.merge(new String(message.getBody(), StandardCharsets.UTF_8), 1, Integer::sum));
            return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
        });
        consumer.start();
        await(() -> {
            consumer.getDefaultMQPushConsumerImpl().doRebalance();
            return !consumer.getDefaultMQPushConsumerImpl().getRebalanceImpl().getProcessQueueTable().isEmpty();
        }, 5);
    }

    @AfterAll
    static void disconnectAndCleanOnlyTestKeys() {
        if (consumer != null) {
            consumer.shutdown();
        }
        if (context != null) {
            context.close();
        }
        if (redis != null) {
            redis.delete(List.of(RedisConstants.SECKILL_STOCK_KEY + VOUCHER,
                    RedisConstants.SECKILL_ORDER_KEY + VOUCHER,
                    RedisConstants.SECKILL_RESERVATION_KEY + VOUCHER,
                    RedisConstants.SECKILL_TRANSACTION_KEY + FIRST_ORDER,
                    RedisConstants.SECKILL_TRANSACTION_KEY + (FIRST_ORDER + 1),
                    RedisConstants.SECKILL_TRANSACTION_KEY + (FIRST_ORDER + 2)));
        }
        if (connection != null) {
            connection.destroy();
        }
    }

    @Test
    @Timeout(30)
    void brokerDeliversAcceptedAndRecoveredTransactionsButRollsBackUnexecutedOne() throws Exception {
        String accepted = message(FIRST_ORDER, 1);
        assertEquals(LocalTransactionState.COMMIT_MESSAGE,
                mq.sendMessageInTransaction(TOPIC, MessageBuilder.withPayload(accepted).build(), null)
                        .getLocalTransactionState());
        await(() -> deliveries.containsKey(accepted), 5);
        assertEquals("2", redis.opsForValue().get(RedisConstants.SECKILL_STOCK_KEY + VOUCHER));

        String replyLost = message(FIRST_ORDER + 1, 2);
        assertEquals(LocalTransactionState.UNKNOW,
                mq.sendMessageInTransaction(TOPIC, MessageBuilder.withPayload(replyLost).build(), null)
                        .getLocalTransactionState());
        await(() -> deliveries.containsKey(replyLost), 10);
        assertTrue(checks.get() > 0, "A real Broker check must recover the unknown transaction");
        assertEquals("1", redis.opsForValue().get(RedisConstants.SECKILL_STOCK_KEY + VOUCHER));

        String unexecuted = message(FIRST_ORDER + 2, 3);
        assertEquals(LocalTransactionState.UNKNOW,
                mq.sendMessageInTransaction(TOPIC, MessageBuilder.withPayload(unexecuted).build(), null)
                        .getLocalTransactionState());
        await(() -> (VOUCHER + ":3:-2").equals(redis.opsForValue()
                .get(RedisConstants.SECKILL_TRANSACTION_KEY + (FIRST_ORDER + 2))), 5);
        Thread.sleep(1000);
        // RocketMQ may redeliver; the production database consumer provides business idempotency.
        assertEquals(Set.of(accepted, replyLost), deliveries.keySet(), "Rejected order must not be delivered");
        assertEquals("1", redis.opsForValue().get(RedisConstants.SECKILL_STOCK_KEY + VOUCHER));
        assertFalse(redis.opsForSet().isMember(RedisConstants.SECKILL_ORDER_KEY + VOUCHER, "3"));
        System.out.println("Observed accepted transaction delivery counts: " + deliveries.values());
    }

    private static String message(long orderId, long userId) {
        return "{\"id\":" + orderId + ",\"userId\":" + userId + ",\"voucherId\":" + VOUCHER + "}";
    }

    private static void await(BooleanSupplier condition, int seconds) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds);
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
            Thread.sleep(50);
        }
        assertTrue(condition.getAsBoolean(), "Expected Broker/consumer condition was not reached before timeout");
    }
}

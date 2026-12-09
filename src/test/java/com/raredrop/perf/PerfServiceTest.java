package com.raredrop.perf;

import com.raredrop.common.RedisKeys;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.test.context.ActiveProfiles;

import java.util.HashSet;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@ActiveProfiles("perf")
class PerfServiceTest {
    @Autowired PerfService perf;
    @Autowired StringRedisTemplate redis;

    @Test
    void usersAreIdempotentAndTokensAreUsable() {
        List<String> first = perf.createUsersWithTokens(200);
        List<String> second = perf.createUsersWithTokens(200);
        assertEquals(200, first.size());
        assertEquals(200, new HashSet<>(first).size());
        // 幂等：同一手机号复用同一用户 id，token 不同
        for (int i = 0; i < 200; i += 50) {
            Object id1 = redis.opsForHash().get(RedisKeys.LOGIN_TOKEN + first.get(i), "id");
            Object id2 = redis.opsForHash().get(RedisKeys.LOGIN_TOKEN + second.get(i), "id");
            assertNotNull(id1);
            assertEquals(id1, id2);
            assertEquals("USER", redis.opsForHash().get(RedisKeys.LOGIN_TOKEN + first.get(i), "role"));
        }
        Long ttl = redis.getExpire(RedisKeys.LOGIN_TOKEN + first.get(0));
        assertTrue(ttl != null && ttl > 3600);
    }

    @Test
    void adminTokenHasAdminRole() {
        String t = perf.adminToken();
        assertEquals("ADMIN", redis.opsForHash().get(RedisKeys.LOGIN_TOKEN + t, "role"));
        assertEquals("1", redis.opsForHash().get(RedisKeys.LOGIN_TOKEN + t, "id"));
    }
}

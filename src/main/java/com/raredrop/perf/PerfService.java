package com.raredrop.perf;

import com.raredrop.common.RedisKeys;
import lombok.RequiredArgsConstructor;
import org.springframework.context.annotation.Profile;
import org.springframework.data.redis.core.Cursor;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.ScanOptions;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/** 压测造数 / 重置。直接批量写库、流水线写 token，格式与 UserService#issueToken 一致。 */
@Service
@Profile("perf")
@RequiredArgsConstructor
public class PerfService {
    static final long TOKEN_TTL_HOURS = 2;
    private static final List<String> TABLES = List.of("trade_order", "inventory_flow", "pay_order", "check_record", "collection");
    private static final List<String> KEY_PATTERNS = List.of("nft:*", "rd:order:*", "rd:cache:*", "rd:rl:*");

    private final JdbcTemplate jdbc;
    private final StringRedisTemplate redis;

    /** 幂等创建 199xxxxxxxx 用户并为每人签发 token，返回顺序 = 手机号顺序。 */
    public List<String> createUsersWithTokens(int count) {
        if (count <= 0) return List.of();
        List<Object[]> rows = new ArrayList<>(count);
        for (int i = 0; i < count; i++) rows.add(new Object[]{phone(i), "perf_" + i});
        jdbc.batchUpdate("INSERT IGNORE INTO `user` (phone, nick_name, role) VALUES (?, ?, 'USER')", rows);
        // 定长手机号，字符串区间即数值区间
        List<Map<String, Object>> users = jdbc.queryForList(
                "SELECT id, nick_name, role FROM `user` WHERE phone BETWEEN ? AND ? ORDER BY phone", phone(0), phone(count - 1));
        return issueTokens(users);
    }

    public String adminToken() {
        List<Map<String, Object>> admin = jdbc.queryForList("SELECT id, nick_name, role FROM `user` WHERE id = 1");
        if (admin.isEmpty()) throw new IllegalStateException("seeded admin user (id=1) not found");
        return issueTokens(admin).get(0);
    }

    public void reset() {
        for (String t : TABLES) jdbc.execute("TRUNCATE TABLE `" + t + "`");
        for (String pattern : KEY_PATTERNS) {
            List<String> batch = new ArrayList<>();
            try (Cursor<String> cursor = redis.scan(ScanOptions.scanOptions().match(pattern).count(1000).build())) {
                while (cursor.hasNext()) {
                    batch.add(cursor.next());
                    if (batch.size() >= 1000) { redis.delete(batch); batch.clear(); }
                }
            }
            if (!batch.isEmpty()) redis.delete(batch);
        }
    }

    static String phone(int i) { return "199" + String.format("%08d", i); }

    private static byte[] b(Object o) { return String.valueOf(o).getBytes(StandardCharsets.UTF_8); }

    private List<String> issueTokens(List<Map<String, Object>> users) {
        List<String> tokens = new ArrayList<>(users.size());
        redis.executePipelined((RedisCallback<Object>) conn -> {
            for (Map<String, Object> u : users) {
                String token = UUID.randomUUID().toString().replace("-", "");
                tokens.add(token);
                byte[] key = b(RedisKeys.LOGIN_TOKEN + token);
                conn.hashCommands().hMSet(key, Map.of(b("id"), b(u.get("id")), b("nickName"), b(u.get("nick_name")), b("role"), b(u.get("role"))));
                conn.keyCommands().expire(key, TimeUnit.HOURS.toSeconds(TOKEN_TTL_HOURS));
            }
            return null;
        });
        return tokens;
    }
}

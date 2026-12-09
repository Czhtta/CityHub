package com.raredrop.user;

import cn.hutool.core.bean.BeanUtil;
import cn.hutool.core.lang.UUID;
import cn.hutool.core.util.RandomUtil;
import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.raredrop.common.BizException;
import com.raredrop.common.RedisKeys;
import com.raredrop.common.UserDTO;
import com.raredrop.common.interceptor.RefreshTokenInterceptor;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

@Slf4j
@Service
@RequiredArgsConstructor
public class UserService {
    private static final String PHONE_REGEX = "^1[3-9]\\d{9}$";
    private final StringRedisTemplate redis;
    private final UserMapper userMapper;

    public void sendCode(String phone) {
        if (phone == null || !phone.matches(PHONE_REGEX)) throw new BizException("手机号格式错误");
        String key = RedisKeys.LOGIN_CODE + phone;
        Long ttl = redis.getExpire(key, TimeUnit.SECONDS);
        // 同一手机号 60 秒内只能发一次（验证码 5 分钟有效）
        if (ttl != null && ttl > 240) throw new BizException("发送过于频繁");
        String code = RandomUtil.randomNumbers(6);
        redis.opsForValue().set(key, code, 5, TimeUnit.MINUTES);
        log.info("[mock sms] phone={} code={}", phone, code);
    }

    public String login(LoginForm form) {
        if (form == null || form.phone() == null || !form.phone().matches(PHONE_REGEX)) throw new BizException("手机号格式错误");
        String cached = redis.opsForValue().get(RedisKeys.LOGIN_CODE + form.phone());
        if (cached == null || !cached.equals(form.code())) throw new BizException("验证码错误");
        redis.delete(RedisKeys.LOGIN_CODE + form.phone());
        return issueToken(findOrCreate(form.phone()));
    }

    public User findOrCreate(String phone) {
        User user = userMapper.selectOne(new LambdaQueryWrapper<User>().eq(User::getPhone, phone));
        if (user != null) return user;
        user = new User();
        user.setPhone(phone);
        user.setNickName("user_" + RandomUtil.randomString(8));
        user.setRole("USER");
        try {
            userMapper.insert(user);
            return user;
        } catch (DuplicateKeyException e) {
            return userMapper.selectOne(new LambdaQueryWrapper<User>().eq(User::getPhone, phone));
        }
    }

    public String issueToken(User user) {
        String token = UUID.randomUUID().toString(true);
        UserDTO dto = BeanUtil.copyProperties(user, UserDTO.class);
        Map<String, String> map = new HashMap<>();
        map.put("id", dto.getId().toString());
        map.put("nickName", dto.getNickName());
        map.put("role", dto.getRole());
        String key = RedisKeys.LOGIN_TOKEN + token;
        redis.opsForHash().putAll(key, map);
        redis.expire(key, RefreshTokenInterceptor.TOKEN_TTL_MINUTES, TimeUnit.MINUTES);
        return token;
    }
}

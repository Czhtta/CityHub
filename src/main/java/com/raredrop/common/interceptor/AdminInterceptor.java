package com.raredrop.common.interceptor;

import com.raredrop.common.UserDTO;
import com.raredrop.common.UserHolder;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.web.servlet.HandlerInterceptor;

/**
 * 第三层：/admin/** 要求 ADMIN。用 addPathPatterns 注册，与选中 Controller 的路径匹配规则一致；
 * 不能自己 startsWith(getRequestURI())——`/admin;x/...`、`/%61dmin/...` 会绕过字符串判断却仍命中管理接口。
 */
public class AdminInterceptor implements HandlerInterceptor {
    @Override
    public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler) {
        UserDTO user = UserHolder.getUser();
        if (user == null || !"ADMIN".equals(user.getRole())) {
            response.setStatus(user == null ? 401 : 403);
            return false;
        }
        return true;
    }
}

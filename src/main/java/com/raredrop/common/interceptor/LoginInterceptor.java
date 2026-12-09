package com.raredrop.common.interceptor;

import com.raredrop.common.UserDTO;
import com.raredrop.common.UserHolder;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.web.servlet.HandlerInterceptor;

/** 第二层：需要登录的路径没有用户 → 401；/admin/** 还要求 ADMIN 角色 → 403。 */
public class LoginInterceptor implements HandlerInterceptor {
    @Override
    public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler) {
        UserDTO user = UserHolder.getUser();
        if (user == null) {
            response.setStatus(401);
            return false;
        }
        if (request.getRequestURI().startsWith("/admin/") && !"ADMIN".equals(user.getRole())) {
            response.setStatus(403);
            return false;
        }
        return true;
    }
}

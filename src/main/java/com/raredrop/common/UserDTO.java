package com.raredrop.common;

import lombok.Data;

@Data
public class UserDTO {
    private Long id;
    private String nickName;
    /** USER / ADMIN */
    private String role;
}

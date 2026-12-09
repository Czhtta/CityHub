package com.raredrop;

import org.mybatis.spring.annotation.MapperScan;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@EnableScheduling
@MapperScan(basePackages = "com.raredrop", annotationClass = org.apache.ibatis.annotations.Mapper.class)
@SpringBootApplication
public class RareDropApplication {
    public static void main(String[] args) {
        SpringApplication.run(RareDropApplication.class, args);
    }
}

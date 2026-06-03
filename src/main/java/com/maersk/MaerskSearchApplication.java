package com.maersk;

import org.apache.ibatis.annotations.Mapper;
import org.mybatis.spring.annotation.MapperScan;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.ComponentScan;
import org.springframework.scheduling.annotation.EnableAsync;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;

@SpringBootApplication
@EnableScheduling
@MapperScan("com.maersk.mapper")
@EnableAsync

public class MaerskSearchApplication {
    public static void main(String[] args) {
        SpringApplication.run(MaerskSearchApplication.class, args);
        System.out.println("MaerskSearch service start success");
    }
}

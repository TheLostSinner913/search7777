package com.maersk.monitor;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
public class AutoDelSearchDB {
    @Autowired
    private JdbcTemplate jdbcTemplate;

    // 每日凌晨自动执行 delete from maersk_crawler_result
    //@Scheduled(cron = "0 0 0 * * ?")
    public void autoDelSearchDB() {
        jdbcTemplate.execute("DELETE FROM maersk_crawler_result");
        System.out.println("每日自动清理脚本爬虫库完毕");
    }
}

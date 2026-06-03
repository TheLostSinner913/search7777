package com.maersk.config;

import org.apache.commons.compress.utils.Lists;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import tech.powerjob.worker.PowerJobSpringWorker;
import tech.powerjob.worker.common.PowerJobWorkerConfig;
import tech.powerjob.worker.common.constants.StoreStrategy;

import java.util.Collections;

@Configuration
public class PowerJobWorkerConfiguration {
    @Value("${powerjob.worker.app-name}")
    private String appName;

    @Value("${powerjob.worker.max-lightweight-task-num}")
    private Integer maxLightweightTaskNum;
    @Value("${powerjob.worker.max-heavy-task-num}")
    private Integer maxHeavyweightTaskNum;

    @Value("${powerjob.worker.threadPool.threadCount}")
    private Integer threadCount;

    @Bean
    public PowerJobSpringWorker initPowerJobWorker() throws Exception {

        // 1. 创建配置文件
        PowerJobWorkerConfig config = new PowerJobWorkerConfig();
        config.setPort(28889);
        config.setAppName(appName);
        config.setServerAddress(Collections.singletonList("43.157.29.126:7700"));
        // 如果没有大型 Map/MapReduce 的需求，建议使用内存来加速计算
        config.setStoreStrategy(StoreStrategy.DISK);
        // 2. 创建 Worker 对象，设置配置文件（注意 Spring 用户需要使用 PowerJobSpringWorker，而不是 PowerJobWorker）
        config.setMaxLightweightTaskNum(maxLightweightTaskNum);
        config.setMaxHeavyweightTaskNum(maxHeavyweightTaskNum);
        PowerJobSpringWorker worker = new PowerJobSpringWorker(config);
        return worker;
    }
}

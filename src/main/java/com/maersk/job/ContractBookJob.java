package com.maersk.job;

import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.maersk.domain.MaerskBookAccounts2;
import com.maersk.domain.MaerskOrderDetails2;
import com.maersk.service.impl.MaerskBookAccounts2ServiceImpl;
import com.maersk.service.impl.MaerskOrderDetails2ServiceImpl;
import org.quartz.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.data.redis.core.RedisTemplate;

import java.io.IOException;
import java.util.Collections;
import java.util.List;

public class ContractBookJob implements Job {
    private static final Logger log = LoggerFactory.getLogger(ContractBookJob.class);
    @Autowired
    private MaerskBookAccounts2ServiceImpl maerskBookAccounts2Service;
    @Autowired
    @Qualifier("redisTemplate2")
    private RedisTemplate<Object, Object> redisTemplate2;
    @Autowired
    private MaerskOrderDetails2ServiceImpl maerskOrderDetails2Service;
    @Autowired
    private Scheduler scheduler;

    @Override
public void execute(JobExecutionContext jobExecutionContext) throws JobExecutionException {
    JobDetail jobDetail = jobExecutionContext.getJobDetail();
    JobDataMap jobDataMap = jobDetail.getJobDataMap();
    String detailsId = (String) jobDataMap.get("detailsId");
    String command = (String) jobDataMap.get("command");
    log.info("测试合约下单开始执行");
    MaerskOrderDetails2 maerskOrderDetails2ServiceById = maerskOrderDetails2Service.getById(detailsId);
    if (maerskOrderDetails2ServiceById.getBookingNumber() != null) {
        log.info("合约下单已完成");
        return;
    }
    List<MaerskBookAccounts2> accounts2List = maerskBookAccounts2Service.list(Wrappers.<MaerskBookAccounts2>lambdaQuery().eq(MaerskBookAccounts2::getStatus, true).eq(MaerskBookAccounts2::getName, "5X"));
    Collections.shuffle(accounts2List);
    command = command.replace("{account}", accounts2List.get(0).getUsername()).replace("{pwd}", accounts2List.get(0).getPassword());
    log.info("合约下单命令:{}", command);
    ProcessBuilder processBuilder = new ProcessBuilder("bash", "-c", command);
    Process process;
    try {
        process = processBuilder.start();
        int success = process.waitFor();
        if (success==0){
            log.info("合约下单命令执行成功");
            handleJobCompletion(detailsId);
        } else {
            log.warn("合约下单命令执行失败，退出码: {}", success);
        }
    } catch (Exception e) {
        log.error("合约下单命令执行异常: {}", e.getMessage());
    }
}

private void handleJobCompletion(String detailsId) {
    MaerskOrderDetails2 byId = maerskOrderDetails2Service.getById(detailsId);
    if (byId.getBookingNumber() != null) {
        log.info("合约下单成功");
        JobKey jobKey = JobKey.jobKey(detailsId, "MAERSK");
        try {
            if (scheduler.checkExists(jobKey)) {
                scheduler.deleteJob(jobKey);
                log.info("合约下单任务删除成功");
            } else {
                log.info("合约下单任务删除失败");
            }
        } catch (SchedulerException e) {
            throw new RuntimeException(e);
        }
    } else {
        log.info("合约下单失败");
    }
}
}

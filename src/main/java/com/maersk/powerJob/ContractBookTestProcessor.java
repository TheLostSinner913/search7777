package com.maersk.powerJob;

import com.alibaba.fastjson.JSON;
import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.maersk.domain.JobInfo;
import com.maersk.domain.MaerskBookAccounts2;
import com.maersk.domain.MaerskOrderDetails2;
import com.maersk.service.impl.MaerskBookAccounts2ServiceImpl;
import com.maersk.service.impl.MaerskOrderDetails2ServiceImpl;
import com.maersk.utils.SpringContextUtil;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;
import tech.powerjob.worker.core.processor.ProcessResult;
import tech.powerjob.worker.core.processor.TaskContext;
import tech.powerjob.worker.core.processor.sdk.BasicProcessor;
import org.springframework.util.StringUtils;

import javax.annotation.PostConstruct;
import java.util.Collections;
import java.util.List;
import java.util.Map;

@Slf4j
@Component
public class ContractBookTestProcessor implements BasicProcessor {

    // 使用字段注入
    @Autowired
    private MaerskOrderDetails2ServiceImpl maerskOrderDetails2Service;

    @Autowired
    private MaerskBookAccounts2ServiceImpl maerskBookAccounts2Service;

    // 初始化方法，确保Bean不为空
    @PostConstruct
    public void init() {
        log.info("ContractBookTestProcessor初始化");
        if (maerskOrderDetails2Service == null) {
            log.warn("通过自动注入获取maerskOrderDetails2Service失败，尝试从Spring上下文获取");
            maerskOrderDetails2Service = SpringContextUtil.getBean(MaerskOrderDetails2ServiceImpl.class);
        }
        if (maerskBookAccounts2Service == null) {
            log.warn("通过自动注入获取maerskBookAccounts2Service失败，尝试从Spring上下文获取");
            maerskBookAccounts2Service = SpringContextUtil.getBean(MaerskBookAccounts2ServiceImpl.class);
        }
    }

    @Override
    public ProcessResult process(TaskContext taskContext) throws Exception {
        // 再次确保服务不为空
        if (maerskOrderDetails2Service == null) {
            maerskOrderDetails2Service = SpringContextUtil.getBean(MaerskOrderDetails2ServiceImpl.class);
        }
        if (maerskBookAccounts2Service == null) {
            maerskBookAccounts2Service = SpringContextUtil.getBean(MaerskBookAccounts2ServiceImpl.class);
        }

        if (maerskOrderDetails2Service == null) {
            log.error("无法获取maerskOrderDetails2Service，服务不可用");
            return new ProcessResult(false, "系统错误：订单服务不可用");
        }

        if (maerskBookAccounts2Service == null) {
            log.error("无法获取maerskBookAccounts2Service，服务不可用");
            return new ProcessResult(false, "系统错误：账号服务不可用");
        }

        String jobParams = taskContext.getJobParams();
        Map jobDataMap = JSON.parseObject(jobParams, Map.class);
        String command = (String) jobDataMap.get("command");
        String detailsIdStr = (String) jobDataMap.get("detailsId");
        // 参数验证
        if (detailsIdStr == null || detailsIdStr.trim().isEmpty()) {
            log.error("detailsId参数为空或无效");
            return new ProcessResult(false, "detailsId参数为空或无效");
        }

        log.info("合约下单:{}开始执行, 原始参数类型: {}", detailsIdStr, detailsIdStr.getClass().getName());

        // 尝试转换detailsId为Long类型
        Long detailsId;
        try {
            detailsId = Long.valueOf(detailsIdStr);
        } catch (NumberFormatException e) {
            log.error("detailsId[{}]转换为Long类型失败: {}", detailsIdStr, e.getMessage());
            return new ProcessResult(false, "detailsId格式不正确: " + e.getMessage());
        }

        // 有序执行，避免空指针异常
        try {
            // 检查是否能查询到数据
            log.info("开始查询订单详情，detailsId: {}", detailsId);
            MaerskOrderDetails2 maerskOrderDetails2ServiceById = maerskOrderDetails2Service.getById(detailsId);

            if (maerskOrderDetails2ServiceById == null) {
                log.error("未找到订单详情，detailsId: {}, 数据库中可能不存在此记录", detailsId);
                // 打印当前detailsId相近的几条记录，帮助排查问题
                try {
                    List<MaerskOrderDetails2> nearbyRecords = maerskOrderDetails2Service.list(
                        Wrappers.<MaerskOrderDetails2>lambdaQuery()
                        .ge(MaerskOrderDetails2::getId, detailsId - 5)
                        .le(MaerskOrderDetails2::getId, detailsId + 5)
                        .orderByAsc(MaerskOrderDetails2::getId)
                        .last("limit 10")
                    );

                    if (nearbyRecords != null && !nearbyRecords.isEmpty()) {
                        log.info("数据库中附近的detailsId记录: {}",
                            nearbyRecords.stream().map(r -> r.getId().toString()).collect(java.util.stream.Collectors.joining(", ")));
                    } else {
                        log.info("数据库中没有找到ID附近的记录");
                    }
                } catch (Exception e) {
                    log.error("查询附近记录时发生异常: {}", e.getMessage(), e);
                }

                return new ProcessResult(false, "未找到订单详情，请检查detailsId: " + detailsId);
            }

            log.info("成功查询到订单数据: id={}, status={}, bookingNumber={}",
                maerskOrderDetails2ServiceById.getId(),
                maerskOrderDetails2ServiceById.getStatus(),
                maerskOrderDetails2ServiceById.getBookingNumber());

            if (maerskOrderDetails2ServiceById.getBookingNumber() != null) {
                log.info("合约下单已完成");
                JobInfo jobWithNamePresent = PowerJobUtils.isJobWithNamePresent(detailsIdStr, "74");
                if (jobWithNamePresent != null) {
                    log.info("合约下单任务已存在，准备删除");
                    PowerJobUtils.disableJob(jobWithNamePresent.getId());
                    PowerJobUtils.deleteJob(jobWithNamePresent.getId());
                }
                return new ProcessResult(true, "合约下单已完成");
            } else {
                try {
                    List<MaerskBookAccounts2> accounts2List = maerskBookAccounts2Service.list(
                        Wrappers.<MaerskBookAccounts2>lambdaQuery()
                        .eq(MaerskBookAccounts2::getStatus, true)
                        .eq(MaerskBookAccounts2::getName, "5X")
                    );

                    if (accounts2List == null || accounts2List.isEmpty()) {
                        log.warn("未找到可用的账号");
                        return new ProcessResult(false, "未找到可用的账号");
                    }

                    Collections.shuffle(accounts2List);
                    command = command.replace("{account}", accounts2List.get(0).getUsername())
                                    .replace("{pwd}", accounts2List.get(0).getPassword());
                    log.info("合约下单命令:{}", command);

                    ProcessBuilder processBuilder = new ProcessBuilder("bash", "-c", command);
                    Process process;
                    try {
                        process = processBuilder.start();
                        int success = process.waitFor();
                        if (success==0){
                            log.info("合约下单命令执行成功");
                            return new ProcessResult(true, "合约下单命令执行成功");
                        } else {
                            log.warn("合约下单命令执行失败，退出码: {}", success);
                            return new ProcessResult(false, "合约下单命令执行失败，退出码: " + success);
                        }
                    } catch (Exception e) {
                        log.error("合约下单命令执行异常: {}", e.getMessage(), e);
                        return new ProcessResult(false, "合约下单命令执行异常: " + e.getMessage());
                    }
                } catch (Exception e) {
                    log.error("获取账号列表时发生异常: {}", e.getMessage(), e);
                    return new ProcessResult(false, "获取账号列表时发生异常: " + e.getMessage());
                }
            }
        } catch (Exception e) {
            log.error("处理过程中发生未预期的异常: {}", e.getMessage(), e);
            return new ProcessResult(false, "处理过程中发生未预期的异常: " + e.getMessage());
        }
    }
}

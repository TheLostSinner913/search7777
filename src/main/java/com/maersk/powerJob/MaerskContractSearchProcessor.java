package com.maersk.powerJob;

import com.alibaba.fastjson.JSON;
import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.maersk.domain.MaerskSearchAccounts2;
import com.maersk.service.impl.MaerskSearchAccounts2ServiceImpl;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Component;
import tech.powerjob.worker.core.processor.ProcessResult;
import tech.powerjob.worker.core.processor.TaskContext;
import tech.powerjob.worker.core.processor.sdk.BasicProcessor;

import javax.annotation.PostConstruct;
import java.io.IOException;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.*;

@Component
@Slf4j
public class MaerskContractSearchProcessor implements BasicProcessor {
    @Autowired
    private MaerskSearchAccounts2ServiceImpl maerskSearchAccounts2Service;
    @Autowired
    @Qualifier("redisTemplate2")
    private RedisTemplate<Object, Object> redisTemplate2;
    @Autowired
    @Qualifier("redisTemplate1")
    private RedisTemplate<Object, Object> redisTemplate1;
    @Autowired
    @Qualifier("redisTemplate3")
    private RedisTemplate<Object, Object> redisTemplate3;
    private static final ConcurrentHashMap<Integer, List<MaerskSearchAccounts2>> accountCache = new ConcurrentHashMap<>();
    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(1);
    @PostConstruct
    public void init() {
        // 初始化缓存
        updateCache();
        // 每小时更新一次缓存
        scheduler.scheduleAtFixedRate(this::updateCache, 1, 1, TimeUnit.HOURS);
    }
    private void updateCache() {
        int teamId = 74; // 假设 teamId 是固定的
        List<MaerskSearchAccounts2> accountList = maerskSearchAccounts2Service.list(Wrappers.<MaerskSearchAccounts2>lambdaQuery().eq(MaerskSearchAccounts2::getTeamId, teamId).eq(MaerskSearchAccounts2::getStatus, true));
        accountCache.put(teamId, accountList);
        log.info("缓存已更新");
    }

    @Override
    public ProcessResult process(TaskContext context) {
        log.info("合约查询任务开始执行");
        Process process = null;

        try {
            String jobParams = context.getJobParams();
            Map jobDataMap = JSON.parseObject(jobParams, Map.class);
            String command = (String) jobDataMap.get("command");
            String teamId = (String) jobDataMap.get("teamId");
            String polCode = (String) jobDataMap.get("polCode");
            String podCode = (String) jobDataMap.get("podCode");
            String cntrType = (String) jobDataMap.get("cntrType");
            String contractNumber = (String) jobDataMap.get("contractNumber");
            int cargoWeight = (int) (Math.random() * 23000 + 2000);
            String day = LocalDate.now().plusDays(1).format(DateTimeFormatter.ofPattern("yyyy-MM-dd"));
            command = command.replace("{cargoWeight}", String.valueOf(cargoWeight)).replace("{day}",day);
            // 从缓存中获取账号列表
            List<MaerskSearchAccounts2> maerskSearchAccountList = accountCache.computeIfAbsent(Integer.valueOf(teamId), k -> {
                log.info("本地缓存未命中，从MySQL查询账号列表");
                return maerskSearchAccounts2Service.list(Wrappers.<MaerskSearchAccounts2>lambdaQuery().eq(MaerskSearchAccounts2::getTeamId, teamId).eq(MaerskSearchAccounts2::getStatus, true));
            });
            MaerskSearchAccounts2 maerskSearchAccounts2 = chooseOneSearchAccount(maerskSearchAccountList);
            if (maerskSearchAccounts2 == null) {
                log.warn("账号池耗尽当天次数");
                return new ProcessResult(false, "账号池耗尽当天次数");
            }
            String username = maerskSearchAccounts2.getUsername();
            String password = maerskSearchAccounts2.getPassword();
            command = command.replace("{account}", username).replace("{pwd}", password).replace("{id}", contractNumber+"_"+polCode+"_"+podCode+"_"+cntrType);
            log.info("调用合约下单查询命令：" + command);
            //获取本日日期
            LocalDate today = LocalDate.now();
            String todayTotalKey= today+":totalContractInvoke";
            redisTemplate3.opsForValue().increment(todayTotalKey);

            // 使用改进的命令执行方法
            ProcessBuilder processBuilder = new ProcessBuilder("bash", "-c", command);
            final Process finalProcess = processBuilder.start();
            process = finalProcess; // 将进程赋值给外部作用域变量

            // 使用CompletableFuture和超时机制来避免线程中断问题
            boolean completed = false;
            try {
                CompletableFuture<Boolean> future = CompletableFuture.supplyAsync(() -> {
                    try {
                        return finalProcess.waitFor(60, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        log.warn("命令执行等待被中断", e);
                        Thread.currentThread().interrupt(); // 重新设置中断标志
                        return false;
                    }
                });

                completed = future.get(65, TimeUnit.SECONDS); // 给CompletableFuture本身也设置一个超时

                if (completed) {
                    // 命令正常执行完成，更新统计信息
                    updateSearchStatistics(username, Integer.parseInt(teamId));
                    log.info("命令执行成功: {}", command);
                } else {
                    log.warn("命令执行超时，已被终止: {}", command);
                }
            } catch (ExecutionException | TimeoutException e) {
                log.error("执行命令发生异常", e);
                if (finalProcess.isAlive()) {
                    finalProcess.destroyForcibly();
                }
            }
        } catch (Exception e) {
            log.error("任务执行过程中发生异常", e);
            if (process != null && process.isAlive()) {
                process.destroyForcibly();
            }
        } finally {
            if (process != null && process.isAlive()) {
                process.destroyForcibly();
            }
        }

        return new ProcessResult(true, "任务成功完成！");
    }

    /**
     * 更新搜索统计信息
     * @param username 用户名
     * @param teamId 团队ID
     */
    private void updateSearchStatistics(String username, int teamId) {
        Boolean hasSearchByAccount = redisTemplate1.hasKey("MaerskSpeed:" + username);
        if (Boolean.TRUE.equals(hasSearchByAccount)) {
            redisTemplate1.opsForValue().increment("MaerskSpeed:" + username);
        } else {
            redisTemplate1.opsForValue().set("MaerskSpeed:" + username, 1, 24, TimeUnit.HOURS);
        }

        Boolean hasSearchByUserId = redisTemplate1.hasKey("MaerskSpeed:" + teamId);
        if (Boolean.TRUE.equals(hasSearchByUserId)) {
            redisTemplate1.opsForValue().increment("MaerskSpeed:" + teamId);
        } else {
            redisTemplate1.opsForValue().set("MaerskSpeed:" + teamId, 1, 24, TimeUnit.HOURS);
        }
    }

    private MaerskSearchAccounts2 chooseOneSearchAccount(List<MaerskSearchAccounts2> maerskSearchAccountList) {
        Collections.shuffle(maerskSearchAccountList);
        for (MaerskSearchAccounts2 account : maerskSearchAccountList) {
            Boolean login = redisTemplate2.hasKey("LoginKeep:" + account.getUsername());
            if (Boolean.FALSE.equals(login)) {
                continue;
            } else {
                return account;
            }
        }
        return null;
    }

    // 已弃用，改为直接在process方法中处理
    @Deprecated
    private void executeCommand(String command, String username, int teamId) throws IOException, InterruptedException {
        Process process = null;
        try {
            ProcessBuilder processBuilder = new ProcessBuilder("bash", "-c", command);
            process = processBuilder.start();
            boolean finished = process.waitFor(30, TimeUnit.SECONDS);
            if (!finished) {
                process.destroy(); // kill the process if it's not finished within the timeout
                log.warn("执行命令失败：" + command);
                throw new RuntimeException("Command execution timeout");
            } else {
                Boolean hasSearchByAccount = redisTemplate1.hasKey("MaerskSpeed:" + username);
                if (Boolean.TRUE.equals(hasSearchByAccount)) {
                    redisTemplate1.opsForValue().increment("MaerskSpeed:" + username);
                } else {
                    redisTemplate1.opsForValue().set("MaerskSpeed:" + username, 1, 24, TimeUnit.HOURS);
                }
                Boolean hasSearchByUserId = redisTemplate1.hasKey("MaerskSpeed:" + teamId);
                if (Boolean.TRUE.equals(hasSearchByUserId)) {
                    redisTemplate1.opsForValue().increment("MaerskSpeed:" + teamId);
                } else {
                    redisTemplate1.opsForValue().set("MaerskSpeed:" + teamId, 1, 24, TimeUnit.HOURS);
                }
            }
        } catch (IOException | InterruptedException e) {
            log.error("执行命令过程中发生异常", e);
            throw e;
        } finally {
            if (process != null) {
                process.destroy();
            }
        }
    }
}

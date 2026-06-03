package com.maersk.powerJob;


import com.alibaba.fastjson.JSON;
import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.maersk.domain.*;
import com.maersk.service.impl.*;
import com.maersk.utils.MyUtils;
import lombok.extern.slf4j.Slf4j;
import org.apache.tomcat.util.threads.ThreadPoolExecutor;
import org.springframework.amqp.AmqpException;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessagePostProcessor;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.mail.MailProperties;
import org.springframework.context.ApplicationContext;
import org.springframework.core.task.TaskExecutor;
import org.springframework.data.redis.core.Cursor;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.ScanOptions;
import org.springframework.mail.javamail.JavaMailSender;
import org.springframework.mail.javamail.MimeMessageHelper;
import org.springframework.scheduling.annotation.Async;
import org.thymeleaf.context.Context;
import tech.powerjob.worker.core.processor.ProcessResult;
import tech.powerjob.worker.core.processor.TaskContext;
import org.springframework.stereotype.Component;
import tech.powerjob.worker.core.processor.sdk.BasicProcessor;
import tech.powerjob.worker.log.OmsLogger;

import javax.annotation.PostConstruct;
import javax.mail.MessagingException;
import javax.mail.internet.MimeMessage;
import java.io.IOException;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.*;
import java.util.concurrent.*;
import java.util.stream.Collectors;

@Component
@Slf4j
public class SearchProcessor implements BasicProcessor {
    @Autowired
    private JavaMailSender mailSender;
    @Autowired
    private MailProperties mailProperties;
    @Autowired
    @Qualifier("rabbitTemplate2")
    private RabbitTemplate rabbitTemplate2;
    @Autowired
    @Qualifier("redisTemplate1")
    private RedisTemplate<Object, Object> redisTemplate1;

    @Autowired
    @Qualifier("redisTemplate2")
    private RedisTemplate<Object, Object> redisTemplate2;

    @Autowired
    @Qualifier("redisTemplate3")
    private RedisTemplate<Object, Object> redisTemplate3;
    @Autowired
    private MaerskSearchAccounts2ServiceImpl maerskSearchAccounts2Service;
    // 创建一个自定义的线程池
/*    private static final ExecutorService customThreadPool = new CustomThreadPoolExecutor(
            1000, // 核心线程数
            2000, // 最大线程数
            120L, // 空闲线程存活时间
            TimeUnit.SECONDS,
            new LinkedBlockingQueue<>(500) // 阻塞队列容量
    );*/
    //private static final ExecutorService customThreadPool = Executors.newCachedThreadPool();
    private static final Map<String, List<String>> emailMap = new HashMap<>();

    static {
        emailMap.put("CNTNG", Arrays.asList("zhangws@qdgenson.com", "an.kang@spotallkinds.com"));
        emailMap.put("CNTAO", Arrays.asList("liyan@qdgenson.com", "an.kang@spotallkinds.com"));
        emailMap.put("CNNGB", Arrays.asList("willwang@qdgenson.com", "xueyan@nb-hj.com", "an.kang@spotallkinds.com"));
        emailMap.put("CNSHA", Arrays.asList("1767922465@qq.com", "an.kang@spotallkinds.com"));
        emailMap.put("CNYTN", Arrays.asList("xin.liu@qdgenson.com", "an.kang@spotallkinds.com"));
    }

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
        // 禁用OmsLogger记录日志
        // 直接使用本地日志
        Process process = null;
        try {
            String jobParams = context.getJobParams();
            Map jobDataMap = JSON.parseObject(jobParams, Map.class);
            // 任务处理逻辑
            int teamId = 74;
            String idPre = (String) jobDataMap.get("id");
            //String polCode = (String) jobDataMap.get("polCode");
            //String podCode = (String) jobDataMap.get("podCode");
            String cntrType = (String) jobDataMap.get("cntrType");
            //String polMode = (String) jobDataMap.get("polMode");
            String podMode = (String) jobDataMap.get("podMode");
            String podMSK = (String) jobDataMap.get("podMSK");
            String polMSK = (String) jobDataMap.get("polMSK");
            String command = (String) jobDataMap.get("command");
            String taskMapping = MyUtils.taskMapping(polMSK, podMSK, "CY", cntrType);
            if (taskMapping!=null){
                command=command+" --task_index="+"'"+"task_"+taskMapping+"'";
            }
            int cargoWeight = (int) (Math.random() * 23000 + 2000);
            command = command.replace("{cargoWeight}", String.valueOf(cargoWeight));
            String cntrTypeByMSK = (String) jobDataMap.get("cntrTypeByMSK");
            String mainId = (String) jobDataMap.get("mainId");
            int maxCount = 250;
            // 从缓存中获取账号列表
            List<MaerskSearchAccounts2> maerskSearchAccountList = accountCache.computeIfAbsent(teamId, k -> {
                log.info("本地缓存未命中，从MySQL查询账号列表");
                return maerskSearchAccounts2Service.list(Wrappers.<MaerskSearchAccounts2>lambdaQuery().eq(MaerskSearchAccounts2::getTeamId, teamId).eq(MaerskSearchAccounts2::getStatus, true));
            });
            /*List<MaerskSearchAccounts2> maerskSearchAccountList = maerskSearchAccounts2Service.list(Wrappers.<MaerskSearchAccounts2>lambdaQuery().eq(MaerskSearchAccounts2::getTeamId, teamId).eq(MaerskSearchAccounts2::getStatus, true));*/
            MaerskSearchAccounts2 maerskSearchAccounts2 = chooseOneSearchAccount2(maxCount, maerskSearchAccountList);
            if (maerskSearchAccounts2 == null) {
                log.warn("账号池耗尽当天次数");
                return new ProcessResult(false, "账号池耗尽当天次数");
            }
            String username = maerskSearchAccounts2.getUsername();
            String password = maerskSearchAccounts2.getPassword();
            String id = idPre + "_" + System.currentTimeMillis();
            command = command.replace("{account}", username).replace("{password}", password).replace("{id}", id);
            log.info("调用查询命令：" + command);
            //获取本日日期
            LocalDate today = LocalDate.now();
            String todayTotalKey= today+":totalSearchInvoke";
            redisTemplate3.opsForValue().increment(todayTotalKey);

            ProcessBuilder processBuilder = new ProcessBuilder("bash", "-c", command);
            process = processBuilder.start();

            // 直接在 processor 线程上等待，避免使用 ForkJoinPool.commonPool 造成的并发瓶颈
            boolean completed = false;
            try {
                completed = process.waitFor(60, TimeUnit.SECONDS);
                if (completed) {
                    // 命令正常执行完成，更新统计信息
                    updateSearchStatistics(username, teamId);
                    //log.info("命令执行成功: {}", command);
                } else {
                    log.warn("命令执行超时，已被终止: {}", command);
                    process.destroyForcibly();
                }
            } catch (InterruptedException e) {
                log.warn("命令执行等待被中断", e);
                Thread.currentThread().interrupt();
                if (process.isAlive()) {
                    process.destroyForcibly();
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
        String accountKey = "MaerskSpeed:" + username;
        Long accountVal = redisTemplate1.opsForValue().increment(accountKey);
        if (accountVal != null && accountVal == 1L) {
            redisTemplate1.expire(accountKey, 24, TimeUnit.HOURS);
        }

        String teamKey = "MaerskSpeed:" + teamId;
        Long teamVal = redisTemplate1.opsForValue().increment(teamKey);
        if (teamVal != null && teamVal == 1L) {
            redisTemplate1.expire(teamKey, 24, TimeUnit.HOURS);
        }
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
    private MaerskSearchAccounts2 chooseOneSearchAccount2(int maxCount, List<MaerskSearchAccounts2> maerskSearchAccountList) {
        if (maerskSearchAccountList == null || maerskSearchAccountList.isEmpty()) {
            return null;
        }
        // 不要 shuffle 共享缓存中的 List（非线程安全），直接随机取一个
        int idx = ThreadLocalRandom.current().nextInt(maerskSearchAccountList.size());
        return maerskSearchAccountList.get(idx);
    }
}

package com.maersk.utils;

import com.alibaba.fastjson.JSON;
import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.maersk.domain.MaerskCrawlerResult;
import com.maersk.domain.MaerskMonitorDetails;
import com.maersk.domain.MaerskPriceDetails;
import com.maersk.domain.MaerskSearchAccounts2;
import com.maersk.service.impl.MaerskCrawlerResultServiceImpl;
import com.maersk.service.impl.MaerskMonitorSpeedAccountsServiceImpl;
import com.maersk.service.impl.MaerskSearchAccounts2ServiceImpl;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.*;

@Slf4j
@Component
public class WeeklySearchService {

    @Autowired
    private MaerskCrawlerResultServiceImpl maerskCrawlerResultService;


    @Autowired
    private MaerskMonitorSpeedAccountsServiceImpl maerskMonitorSpeedAccountsService;
    @Autowired
    private MaerskSearchAccounts2ServiceImpl maerskSearchAccounts2Service;
    @Autowired
    @Qualifier("redisTemplate2")
    private RedisTemplate<Object, Object> redisTemplate2;

    public Integer testWeeklyOfSearch(String command, String vesselName) {
        final int MAX_RETRIES = 3;
        for (int attempt = 0; attempt < MAX_RETRIES; attempt++) {
            String idValue1 = generateIdValue(0);
            String idValue2 = generateIdValue(2);
            String idValue3 = generateIdValue(4);

            String command1 = replacePlaceholders(command, idValue1, "0");
            String command2 = replacePlaceholders(command, idValue2, "2");
            String command3 = replacePlaceholders(command, idValue3, "4");

            List<MaerskSearchAccounts2> topThreeAccounts = getTopThreeAccounts();
            if (topThreeAccounts.size() < 3) {
                log.error("可用的活跃账号不足三个。");
                return -1;
            }

            command1 = replaceAccountPlaceholders(command1, topThreeAccounts.get(0));
            command2 = replaceAccountPlaceholders(command2, topThreeAccounts.get(1));
            command3 = replaceAccountPlaceholders(command3, topThreeAccounts.get(2));

            ExecutorService executorService = Executors.newFixedThreadPool(3);
            CountDownLatch latch = new CountDownLatch(3);

            Future<Integer> future1 = submitCommand(executorService, command1, idValue1, latch, 0, vesselName);
            Future<Integer> future2 = submitCommand(executorService, command2, idValue2, latch, 2, vesselName);
            Future<Integer> future3 = submitCommand(executorService, command3, idValue3, latch, 4, vesselName);

            try {
                latch.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                log.error("等待完成时线程被中断", e);
            }

            executorService.shutdown();

            try {
                Integer result1 = future1.get();
                Integer result2 = future2.get();
                Integer result3 = future3.get();
                if (result1 != null) return result1;
                if (result2 != null) return result2;
                if (result3 != null) return result3;
            } catch (InterruptedException | ExecutionException e) {
                log.error("从 Future 中获取结果时出错", e);
            }

            log.info("所有脚本已执行完毕。");
        }
        return null;
    }

    private String generateIdValue(int weekOffset) {
        return LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyyMMddHHmmss")) + "_week" + weekOffset;
    }

    private String replacePlaceholders(String command, String idValue, String weekOffset) {
        //安装akamai
        Set<Object> keys = redisTemplate2.keys("AkamaiJava:*");
        Iterator<Object> iterator = null;
        if (keys != null) {
            iterator = keys.iterator();
        }
        if (keys != null && keys.size() >= 2) {
            String firstKey = (String) iterator.next();
            command = command.replace("{akamai1}", firstKey.split(":")[1]);
            redisTemplate2.delete(firstKey);
        } else {
            log.info("akamai适配失败");
        }
        return command.replace("{id}", idValue).replace("{weekOffset}", weekOffset);
    }

    private List<MaerskSearchAccounts2> getTopThreeAccounts() {
        List<MaerskSearchAccounts2> list = maerskSearchAccounts2Service.list(Wrappers.<MaerskSearchAccounts2>lambdaQuery().eq(MaerskSearchAccounts2::getStatus, true));
        List<MaerskSearchAccounts2> threeList=new ArrayList<>();
        //打乱list
        Collections.shuffle(list);
        for (int i = 0; i < 3; i++) {
            threeList.add(list.get(i));
        }
        return threeList;
    }

    private String replaceAccountPlaceholders(String command, MaerskSearchAccounts2 account) {
        return command.replace("{account}", account.getUsername()).replace("{password}", account.getPassword());
    }

    private Future<Integer> submitCommand(ExecutorService executorService, String command, String idValue, CountDownLatch latch, int weekOffset, String vesselName) {
        log.info("测试weekOffset为{}的脚本：{}", weekOffset, command);
        //return executorService.submit(() -> executeCommand(command, idValue, latch, weekOffset,vesselName));
        return executorService.submit(() -> executeCommand(command, latch, weekOffset,vesselName));
    }


    private Integer executeCommand(String commandTemplate, CountDownLatch latch, int weekOffset, String vesselName) {
        final int MAX_RETRIES = 3;
        //String command;
        String idValue;
        for (int attempt = 0; attempt < MAX_RETRIES; attempt++) {
            idValue = generateIdValue(weekOffset);
            //command = replacePlaceholders(commandTemplate, idValue, String.valueOf(weekOffset));
            ProcessBuilder builder = new ProcessBuilder("bash", "-c", commandTemplate);
            builder.redirectErrorStream(true);
            try {
                Process process = builder.start();
                if (!process.waitFor(45, TimeUnit.SECONDS)) {
                    process.destroy();
                    log.error("脚本执行超时，weekOffset 为 {}，尝试次数：{}", weekOffset, attempt + 1);
                } else if (process.exitValue() != 0) {
                    log.error("脚本执行失败，weekOffset 为 {}，尝试次数：{}", weekOffset, attempt + 1);
                } else {
                    log.info("脚本执行成功，weekOffset 为 {}", weekOffset);
                    latch.countDown();
                    return getWeekOffset(idValue, weekOffset, vesselName);
                }
            } catch (IOException | InterruptedException e) {
                log.error("执行命令时出错，weekOffset 为 {}，尝试次数：{}", weekOffset, attempt + 1, e);
                Thread.currentThread().interrupt();
            }
            log.info("重试脚本，weekOffset 为 {}，尝试次数：{}", weekOffset, attempt + 1);
        }
        return null; // 所有尝试都失败
    }

    private Integer getWeekOffset(String idValue, int weekOffset,String vesselName) {
        //等待1s
        try {
            Thread.sleep(1000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        MaerskCrawlerResult byTaskId = maerskCrawlerResultService.getOne(Wrappers.<MaerskCrawlerResult>lambdaQuery().eq(MaerskCrawlerResult::getUid, idValue));
        if (byTaskId == null) {
            log.error("未找到 id 为 {} 的数据", idValue);
            return null;
        }
        String result = byTaskId.getResult();
        List<MaerskPriceDetails> maerskPriceDetailsList;
        try {
            maerskPriceDetailsList = JSON.parseArray(result, MaerskPriceDetails.class);
        } catch (Exception e) {
            log.error("解析 JSON 数据失败", e);
            maerskPriceDetailsList = new ArrayList<>();
        }
        if (maerskPriceDetailsList == null || maerskPriceDetailsList.isEmpty()) {
            log.error("未找到 id 为 {} 的价格详情", idValue);
            return null;
        }
        return selectShip(vesselName, maerskPriceDetailsList, "someRedisFlag", weekOffset); // 替换 "someVesselName" 为实际值
    }

    public Integer selectShip(String vesselName, List<MaerskPriceDetails> maerskPriceDetailsList, String redisFlag, Integer weekOffSet) {
        vesselName= vesselName.toLowerCase();
        for (MaerskPriceDetails maerskPriceDetails : maerskPriceDetailsList) {
            String vesselName1 = maerskPriceDetails.getShipInfo().getVesselName();
            if (vesselName1==null){
                continue;
            }
            String shipInfo = maerskPriceDetails.getShipInfo().getVesselName().trim().toLowerCase() + "/" + maerskPriceDetails.getShipInfo().getVoyageNumber().toLowerCase();
            log.info("数据:{}",shipInfo);
            log.info("查询:{}",vesselName);
            if (shipInfo.equalsIgnoreCase(vesselName.toLowerCase())) {
                log.info("查询船舶：{}，weekOffset 判定为：{}", vesselName, weekOffSet);
                return weekOffSet;
            }
        }
        log.info("查询船舶：{}，不是正确的 weekOffset：{}", vesselName, weekOffSet);
        return null;
    }
}

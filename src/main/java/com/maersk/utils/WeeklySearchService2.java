package com.maersk.utils;

import com.alibaba.fastjson.JSON;
import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.maersk.domain.MaerskCrawlerResult;
import com.maersk.domain.MaerskPriceDetails;
import com.maersk.domain.MaerskSearchAccounts2;
import com.maersk.service.impl.MaerskCrawlerResultServiceImpl;
import com.maersk.service.impl.MaerskSearchAccounts2ServiceImpl;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.TimeUnit;

@Component
@Slf4j
public class WeeklySearchService2 {
    @Autowired
    private MaerskCrawlerResultServiceImpl maerskCrawlerResultService;
    @Autowired
    private MaerskSearchAccounts2ServiceImpl maerskSearchAccounts2Service;
    @Autowired
    @Qualifier("redisTemplate2")
    private RedisTemplate<Object, Object> redisTemplate2;

    public Boolean testWeeklyOfSearch(String command, String etdBegin, String etdEnd, int week) {
        // 统一转化etd 时间格式
        LocalDate etdBeginDate = null;
        LocalDate etdEndDate = null;
        DateTimeFormatter formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd");

        if (etdBegin != null && !etdBegin.equals("null") && !etdBegin.isEmpty()) {
            etdBeginDate = LocalDate.parse(etdBegin, formatter);
        }
        if (etdEnd != null && !etdEnd.equals("null") && !etdEnd.isEmpty()) {
            etdEndDate = LocalDate.parse(etdEnd, formatter);
        }

        // 生成uid
        String idValue = generateIdValue(week);
        // 安装akamai 和uid
        String commandWithPlaceholders = replacePlaceholders(command, idValue, String.valueOf(week));
        // 安装账密
        List<MaerskSearchAccounts2> accountList = maerskSearchAccounts2Service.list(Wrappers.<MaerskSearchAccounts2>lambdaQuery().eq(MaerskSearchAccounts2::getStatus,true));
        Collections.shuffle(accountList);
        MaerskSearchAccounts2 maerskSearchAccounts2 = accountList.get(0);
        String commandAccount = replaceAccountPlaceholders(commandWithPlaceholders, maerskSearchAccounts2);
        log.info("开启监控查询命令:{}", commandAccount);
        boolean isCommandSuccessful = executeCommandWithRetries(commandAccount, idValue, week);
        if (isCommandSuccessful) {
            List<MaerskPriceDetails> maerskPriceDetailsList = getMaerskPriceDetailsList(idValue);
            return isWithinEtdRange(maerskPriceDetailsList, etdBeginDate, etdEndDate);
        } else {
            return false;
        }
    }

    private Boolean isWithinEtdRange(List<MaerskPriceDetails> maerskPriceDetailsList, LocalDate etdBeginDate, LocalDate etdEndDate) {
        DateTimeFormatter formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd");

        for (MaerskPriceDetails maerskPriceDetails : maerskPriceDetailsList) {
            String fromLocationDateStr = maerskPriceDetails.getShipInfo().getFromLocationDate();
            LocalDate fromLocationDate;

            try {
                // Check if the date string contains a space
                if (fromLocationDateStr.contains(" ")) {
                    fromLocationDateStr = fromLocationDateStr.split(" ")[0]; // Take only the date part
                }
                fromLocationDate = LocalDate.parse(fromLocationDateStr, formatter);
            } catch (Exception e) {
                log.error("解析日期失败: {}", fromLocationDateStr, e);
                continue;
            }

            boolean isAfterEtdBegin = etdBeginDate == null || !fromLocationDate.isBefore(etdBeginDate);
            boolean isBeforeEtdEnd = etdEndDate == null || !fromLocationDate.isAfter(etdEndDate);

            if (isAfterEtdBegin && isBeforeEtdEnd) {
                return true;
            }
        }
        return false;
    }

    private List<MaerskPriceDetails> getMaerskPriceDetailsList(String idValue) {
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
        return maerskPriceDetailsList;
    }

    private String generateIdValue(int weekOffset) {
        return LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyyMMddHHmmss")) + "_week" + weekOffset;
    }

    private String replaceAccountPlaceholders(String command, MaerskSearchAccounts2 account) {
        return command.replace("{account}", account.getUsername()).replace("{password}", account.getPassword());
    }

    private boolean executeCommandWithRetries(String commandTemplate, String idValue, int weekOffset) {
        final int MAX_RETRIES = 3;
        String command;
        for (int attempt = 0; attempt < MAX_RETRIES; attempt++) {
            // 每次重试时重新安装 Akamai
            command = replacePlaceholders(commandTemplate, idValue, String.valueOf(weekOffset));
            ProcessBuilder builder = new ProcessBuilder("bash", "-c", command);
            builder.redirectErrorStream(true);
            try {
                Process process = builder.start();
                if (!process.waitFor(45, TimeUnit.SECONDS)) {
                    process.destroy();
                    log.error("命令超时，weekOffset 为 {}，尝试次数：{}", weekOffset, attempt + 1);
                } else if (process.exitValue() == 0) {
                    List<MaerskPriceDetails> maerskPriceDetailsList = getMaerskPriceDetailsList(idValue);
                    if (maerskPriceDetailsList != null) {
                        return true;
                    } else {
                        log.error("获取 MaerskPriceDetails 结果为 null，weekOffset 为 {}，尝试次数：{}", weekOffset, attempt + 1);
                    }
                } else {
                    log.error("命令执行失败，weekOffset 为 {}，尝试次数：{}", weekOffset, attempt + 1);
                }
            } catch (IOException | InterruptedException e) {
                log.error("执行命令时出错，weekOffset 为 {}，尝试次数：{}", weekOffset, attempt + 1, e);
                Thread.currentThread().interrupt();
            }
            log.info("重试脚本，weekOffset 为 {}，尝试次数：{}", weekOffset, attempt + 1);
        }
        return false;
    }

    private String replacePlaceholders(String command, String idValue, String weekOffset) {
        //安装akamai
/*        Set<Object> keys = redisTemplate2.keys("AkamaiJava:*");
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
        }*/
        return command.replace("{id}", idValue).replace("{weekOffset}", weekOffset);
    }
}

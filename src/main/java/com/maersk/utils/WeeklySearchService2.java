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
        LocalDateTime etdBeginDate = null;
        LocalDateTime etdEndDate = null;
        DateTimeFormatter formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

        if (etdBegin != null && !etdBegin.equals("null") && !etdBegin.isEmpty()) {
            if (!etdBegin.contains(" ")) {
                etdBegin += " 00:00:00";
            }
            etdBeginDate = LocalDateTime.parse(etdBegin, formatter);
        }
        if (etdEnd != null && !etdEnd.equals("null") && !etdEnd.isEmpty()) {
            if (!etdEnd.contains(" ")) {
                etdEnd += " 00:00:00";
            }
            etdEndDate = LocalDateTime.parse(etdEnd, formatter);
        }
        // 生成uid
        String idValue = generateIdValue(week);
        // 安装akamai 和uid
        String commandWithPlaceholders = replacePlaceholders(command, idValue, String.valueOf(week));
        // 安装账密
        List<MaerskSearchAccounts2> accountList = maerskSearchAccounts2Service.list();
        Collections.shuffle(accountList);
        MaerskSearchAccounts2 maerskSearchAccounts2 = accountList.get(0);
        String commandAccount = replaceAccountPlaceholders(commandWithPlaceholders, maerskSearchAccounts2);
        boolean isCommandSuccessful = executeCommandWithRetries(commandAccount, idValue, week);
        if (isCommandSuccessful) {
            List<MaerskPriceDetails> maerskPriceDetailsList = getMaerskPriceDetailsList(idValue);
            if (maerskPriceDetailsList==null){
                return false;
            }else {
                return isWithinEtdRange(maerskPriceDetailsList, etdBeginDate, etdEndDate);
            }
        } else {
            return false;
        }
    }

    private Boolean isWithinEtdRange(List<MaerskPriceDetails> maerskPriceDetailsList, LocalDateTime etdBeginDate, LocalDateTime etdEndDate) {
        DateTimeFormatter formatter1 = DateTimeFormatter.ofPattern("yyyy-MM-dd");
        DateTimeFormatter formatter2 = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

        for (MaerskPriceDetails maerskPriceDetails : maerskPriceDetailsList) {
            String fromLocationDateStr = maerskPriceDetails.getShipInfo().getFromLocationDate();
            LocalDateTime fromLocationDate = null;

            try {
                if (!fromLocationDateStr.contains(" ")) {
                    fromLocationDateStr += " 00:00:00";
                }
                fromLocationDate = LocalDateTime.parse(fromLocationDateStr, formatter2);
            } catch (Exception e) {
                try {
                    fromLocationDate = LocalDateTime.parse(fromLocationDateStr, formatter1);
                } catch (Exception ex) {
                    log.error("解析日期失败: {}", fromLocationDateStr, ex);
                    continue;
                }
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
            command = replacePlaceholders(commandTemplate, idValue, String.valueOf(weekOffset));
            ProcessBuilder builder = new ProcessBuilder("bash", "-c", command);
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
                    return true;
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
}

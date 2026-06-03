package com.maersk.akamai;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.maersk.utils.MyUtils;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestTemplate;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

@Component
@Slf4j
public class AkamaiKeyMonitor {

    @Autowired
    @Qualifier("redisTemplate2")
    private RedisTemplate<Object, Object> redisTemplate;

    // 添加执行状态标志，防止重复执行
    private final AtomicBoolean isExecuting = new AtomicBoolean(false);

    @Value("${akamai.supplement.await-minutes:2}")
    private int supplementAwaitMinutes;

    @Value("${akamai.supplement.await-extra-seconds:30}")
    private int supplementAwaitExtraSeconds;

    // 添加Redis分布式锁key

    @Scheduled(fixedRate = 10000)
    public void monitorAkamaiKeys() throws IOException, InterruptedException {
        log.info("Akamai定时任务");
        String ip = MyUtils.getIp();
        String LOCK_KEY = ip + ":lock";
        // 检查是否已经在执行中
        if (!isExecuting.compareAndSet(false, true)) {
            log.info("上一次补充任务还在执行中，跳过本次检查");
            return;
        }

        try {
            // 尝试获取分布式锁
            Boolean lockAcquired = redisTemplate.opsForValue().setIfAbsent(LOCK_KEY, "locked", 10, TimeUnit.SECONDS);
            if (!Boolean.TRUE.equals(lockAcquired)) {
                //log.info("其他实例正在执行补充任务，跳过本次检查");
                return;
            }

            try {
                executeMonitorTask(ip);
            } finally {
                // 释放分布式锁
                redisTemplate.delete(LOCK_KEY);
            }
        } finally {
            // 重置执行状态
            isExecuting.set(false);
        }
    }

    private void executeMonitorTask(String ip) throws IOException, InterruptedException {
        Boolean exists = redisTemplate.hasKey(ip);
        int size = 0;
        long currentTime = System.currentTimeMillis();
        long expirationTime = currentTime - TimeUnit.MINUTES.toMillis(58);

        if (Boolean.TRUE.equals(exists)) {
            // 移除过期的元素
            redisTemplate.opsForZSet().removeRangeByScore(ip, 0, expirationTime);
            //log.info("清除即将过期/已经过期的akamai");

            // 重新获取清理后的数量
            size = redisTemplate.opsForZSet().size(ip).intValue();
            log.info("当前akamai数量:{}", size);
        }

        if (size <= 3000) {
            int needCount = 3000 - size;
            //限制最大补充量为500
            if (needCount>2000){
                needCount=2000;
            }
            //log.info("补充专用akamai:{}", needCount);
            handleInsufficientKeys(needCount,ip);
        } else {
            //log.info("akamai数量充足:{}", size);
        }
    }

    private void handleInsufficientKeys(int need, String ip) throws IOException, InterruptedException {
        // 再次检查当前数量，防止在执行过程中其他线程已经补充了
        int currentSize = redisTemplate.opsForZSet().size(ip).intValue();
        if (currentSize >= 3000) {
            //log.info("检测到akamai数量已充足，取消补充任务");
            return;
        }

        // 重新计算实际需要补充的数量
        int actualNeed = Math.min(need, 3000 - currentSize);
        if (actualNeed <= 0) {
            //log.info("无需补充akamai");
            return;
        }

        double result = Math.ceil((double) actualNeed / 80);
        int threadCount = (int) result;
        //log.info("启动{}个线程补充{}个akamai", threadCount, actualNeed);

        ExecutorService executorService = Executors.newFixedThreadPool(threadCount);

        try {
            for (int i = 0; i < threadCount; i++) {
                executorService.submit(() -> {
                    try {
                        // 检查线程是否已被中断
                        if (Thread.currentThread().isInterrupted()) {
                            log.warn("线程已被中断，取消当前任务");
                            return;
                        }

                        // 使用更稳健的方式获取集合大小
                        int beforeAdd;
                        try {
                            beforeAdd = redisTemplate.opsForZSet().size(ip).intValue();
                        } catch (Exception e) {
                            if (e.getCause() instanceof InterruptedException) {
                                log.warn("获取集合大小时线程被中断，取消当前任务");
                                return;
                            }
                            log.error("获取集合大小失败", e);
                            return;
                        }

                        if (beforeAdd >= 3000) {
                            //log.info("线程检测到akamai数量已充足，停止补充");
                            return;
                        }

                        long currentTimeScore = System.currentTimeMillis();
                        // 采用“边生成边写入 Redis”的方式：即使线程池超时/强制关闭，也能保留已生成的 telemetry
                        AkamaiNOProxy.getSensorAndConsume(50, telemetry -> {
                            if (Thread.currentThread().isInterrupted()) {
                                return;
                            }

                            int currentCount;
                            try {
                                currentCount = redisTemplate.opsForZSet().size(ip).intValue();
                            } catch (Exception e) {
                                if (e.getCause() instanceof InterruptedException) {
                                    log.warn("获取当前 akamai 数量时线程被中断");
                                    return;
                                }
                                log.error("获取当前 akamai 数量失败", e);
                                return;
                            }

                            if (currentCount >= 3000) {
                                return;
                            }

                            try {
                                redisTemplate.opsForZSet().add(ip, telemetry, currentTimeScore);
                            } catch (Exception e) {
                                if (e.getCause() instanceof InterruptedException) {
                                    log.warn("写入 telemetry 到 Redis 时线程被中断");
                                    return;
                                }
                                log.error("写入 telemetry 到 Redis 失败", e);
                            }
                        });
                    } catch (Exception e) {
                        log.error("补充akamai时发生异常", e);
                    }
                });
            }
        } finally {
            executorService.shutdown();
            log.info("补充任务线程池等待超时配置：主等待={}分钟，额外等待={}秒", supplementAwaitMinutes, supplementAwaitExtraSeconds);
            if (!executorService.awaitTermination(supplementAwaitMinutes, TimeUnit.MINUTES)) {
                log.warn("补充任务超时，准备关闭线程池（主等待={}分钟）", supplementAwaitMinutes);
                try {
                    if (!executorService.awaitTermination(supplementAwaitExtraSeconds, TimeUnit.SECONDS)) {
                        log.warn("线程未能在额外时间内完成，强制关闭（额外等待={}秒）", supplementAwaitExtraSeconds);
                        executorService.shutdownNow();
                    }
                } catch (InterruptedException ie) {
                    log.warn("等待线程池关闭时被中断", ie);
                    Thread.currentThread().interrupt();
                    executorService.shutdownNow();
                }
            }
        }
    }

    private List<String> getProxyList(Integer count) {
        List<String> proxyList = new ArrayList<>();
        RestTemplate restTemplate = new RestTemplate();
        // 创建一个ObjectMapper实例
        ObjectMapper objectMapper = new ObjectMapper();
        String getProxyIp = "http://zltiqu.pyhttp.taolop.com/getip?count={count}&neek=104544&type=2&yys=0&port=1&sb=&mr=1&sep=0&ts=1";
        getProxyIp=getProxyIp.replace("{count}",String.valueOf(count+3));
        int maxRetry = 3; // 设置最大重试次数
        for (int attempt = 0; attempt < maxRetry; attempt++) {
            try {
                String response = restTemplate.getForObject(getProxyIp, String.class);
                JSONObject jsonObjectIP = JSON.parseObject(response);
                // 解析JSON数据
                JsonNode root = objectMapper.readTree(response);
                Boolean success = root.get("success").asBoolean();
                if (!success) {
                    log.error("akamai大库获取代理ip失败 " + (attempt + 1));
                    continue;
                }
                JSONArray list = jsonObjectIP.getJSONArray("data");
                for (int i = 0; i < list.size(); i++) {
                    JSONObject item = list.getJSONObject(i);
                    String server = item.getString("ip");
                    int port = item.getIntValue("port");
                    String result = server + "_" + port;
                    proxyList.add(result);
                }
                if (proxyList.size() >= count) {
                    break; // 如果获取到足够的代理IP，就退出循环
                }
            } catch (Exception e) {
                // 如果发生异常，记录错误并继续下一次尝试
                log.error("Failed to get proxy list, attempt " + (attempt + 1), e);
            }
        }
        if (proxyList.size() < count) {
            log.info("After " + maxRetry + " attempts, did not get enough proxy IPs");
        }
        return proxyList;
    }
}

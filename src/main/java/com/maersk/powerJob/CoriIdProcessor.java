package com.maersk.powerJob;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.maersk.domain.AkamaiPostEntity;
import com.maersk.domain.MaerskBookAccounts2;
import com.maersk.domain.MaerskOrderDetails2;
import com.maersk.service.impl.MaerskBookAccounts2ServiceImpl;
import com.maersk.service.impl.MaerskOrderDetails2ServiceImpl;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.client.RestTemplate;
import org.springframework.web.util.UriComponentsBuilder;
import tech.powerjob.worker.core.processor.ProcessResult;
import tech.powerjob.worker.core.processor.TaskContext;
import tech.powerjob.worker.core.processor.sdk.BasicProcessor;

import java.io.IOException;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.*;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

@Slf4j
@Component
public class CoriIdProcessor implements BasicProcessor {
    @Autowired
    private MaerskOrderDetails2ServiceImpl maerskOrderDetails2Service;
    @Autowired
    @Qualifier("redisTemplate2")
    private RedisTemplate<Object, Object> redisTemplate2;
    @Autowired
    @Qualifier("redisTemplate3")
    private RedisTemplate<Object, Object> redisTemplate3;
    @Autowired
    private MaerskBookAccounts2ServiceImpl maerskBookAccounts2Service;
    private static final String currentBasicKey = "corid_{account}_{id}";
    private static final String oldBasicKey = "coridHistory_{account}_{id}";
    @Override
    public ProcessResult process(TaskContext context) throws Exception {
        LocalDate today = LocalDate.now();
        String todayCoridInvokeKey = today + ":totalCoridInvoke";
        String todayCoridSuccessKey = today + ":totalCoridSuccess";
        // 获取任务参数
        String jobParams = context.getJobParams();
        Map jobDataMap = JSON.parseObject(jobParams, Map.class);
        String orderId = (String) jobDataMap.get("orderId");
        List<MaerskOrderDetails2> maerskOrderDetails = maerskOrderDetails2Service.list(Wrappers.<MaerskOrderDetails2>lambdaQuery().eq(MaerskOrderDetails2::getOrderId, orderId).isNull(MaerskOrderDetails2::getBookingNumber));
        // 创建一个任务数量大小的线程池
        ExecutorService executorService = Executors.newFixedThreadPool(maerskOrderDetails.size());
        try {
            for (MaerskOrderDetails2 maerskOrderDetail : maerskOrderDetails) {
                executorService.submit(() -> {
                    String currentCoridKey = currentBasicKey.replace("{account}", maerskOrderDetail.getAccount()).replace("{id}", "MAERSK_BOOK_" + maerskOrderDetail.getId());
                    String oldCoridKey = oldBasicKey.replace("{account}", maerskOrderDetail.getAccount()).replace("{id}", "MAERSK_BOOK_" + maerskOrderDetail.getId());
                    Long expire = redisTemplate2.getExpire(currentCoridKey);
                    if (expire >= 25) {
                        log.info("coriId已经存在,不需要重新生成");
                        return;
                    } else {
                        String currentCorid = (String) redisTemplate2.opsForValue().get(currentCoridKey);
                        String oldCorid = (String) redisTemplate2.opsForValue().get(oldCoridKey);
                        log.info("当前coriId:{}", currentCorid);
                        log.info("旧coriId:{}", oldCorid);
                        log.info("准备生成or替换{}的Corid", maerskOrderDetail.getId());
                        redisTemplate3.opsForValue().increment(todayCoridInvokeKey);
                        try {
                            productCorid(maerskOrderDetail, currentCoridKey, todayCoridSuccessKey,currentCorid,oldCorid,oldCoridKey);
                        } catch (IOException | InterruptedException e) {
                            throw new RuntimeException(e);
                        }
                    }
                });
            }
        } finally {
            executorService.shutdown();
            try {
                if (!executorService.awaitTermination(60, TimeUnit.SECONDS)) {
                    executorService.shutdownNow();
                }
            } catch (InterruptedException e) {
                executorService.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }
        return new ProcessResult(true, "coriId执行完毕" + orderId);
    }
    @Transactional(rollbackFor = Exception.class)
    public void productCorid(MaerskOrderDetails2 maerskOrderDetail, String currentKey, String todayCoridSuccessKey, String currentCorid, String oldCorid, String oldKey) throws IOException, InterruptedException {
        String originCommand = redisTemplate2.opsForValue().get("coridCommand:" + maerskOrderDetail.getId()).toString();
        String account = maerskOrderDetail.getAccount();
        Boolean LoginKeep = redisTemplate2.hasKey("LoginKeep:" + account);
        if (!LoginKeep) {
            log.info("{}登录失效,切换生成corid的账号", account);
            Pattern accountPattern = Pattern.compile("--account\u003d\u0027(.*?)\u0027");
            Pattern passwordPattern = Pattern.compile("--password\u003d\u0027(.*?)\u0027");
            ///准备替换账号密码
            // 查找旧账号
            MaerskBookAccounts2 oldAccountEntity = maerskBookAccounts2Service.getOne(Wrappers.<MaerskBookAccounts2>lambdaQuery().eq(MaerskBookAccounts2::getUsername, account));
            if (oldAccountEntity == null) {
                log.error("未找到旧账号: {}", account);
                return;
            }
            // 获取旧账号的 business
            String business = oldAccountEntity.getBusiness();
            // 查找 business 中 occupy 最小的账号
            List<MaerskBookAccounts2> accountsInBusiness = maerskBookAccounts2Service.list(
                    Wrappers.<MaerskBookAccounts2>lambdaQuery()
                            .eq(MaerskBookAccounts2::getBusiness, business)
                            .eq(MaerskBookAccounts2::getStatus, true)
                            .ne(MaerskBookAccounts2::getUsername, oldAccountEntity.getUsername()) // 排除旧账号
            );
            MaerskBookAccounts2 newAccountEntity = accountsInBusiness.stream()
                    .min(Comparator.comparingInt(MaerskBookAccounts2::getOccupy))
                    .orElse(null);
            if (newAccountEntity == null) {
                log.error("未找到 business 为 {} 的账号", business);
                return;
            }
            // 更新 occupy 值
            oldAccountEntity.setOccupy(oldAccountEntity.getOccupy() - 1);
            newAccountEntity.setOccupy(newAccountEntity.getOccupy() + 1);
            maerskBookAccounts2Service.updateBatchById(Arrays.asList(oldAccountEntity, newAccountEntity));
            maerskOrderDetail.setAccount(newAccountEntity.getUsername());
            maerskOrderDetail.setPassword(newAccountEntity.getPassword());
            maerskOrderDetail.setUpdateTime(LocalDateTime.now());
            maerskOrderDetails2Service.updateById(maerskOrderDetail);
            log.info("订单:{}账号切换成功: {} -> {}",maerskOrderDetail.getId(),account, newAccountEntity.getUsername());
            // 设置新账号和新密码
            String newAccount = newAccountEntity.getUsername();
            String newPassword = newAccountEntity.getPassword();

            Matcher accountMatcher = accountPattern.matcher(originCommand);
            if (accountMatcher.find()) {
                originCommand = originCommand.replace(accountMatcher.group(1), newAccount);
                log.info("corid命令替换下单账号:{}->{}", accountMatcher.group(1), newAccount);
            }
            // 替换 password
            Matcher passwordMatcher = passwordPattern.matcher(originCommand);
            if (passwordMatcher.find()) {
                originCommand = originCommand.replace(passwordMatcher.group(1), newPassword);
            }
            //替换为新命令
            redisTemplate2.opsForValue().set("coridCommand:" + maerskOrderDetail.getId(), originCommand);
            String url = "http://172.28.16.8:9999/UpdatePJParams";
            RestTemplate restTemplate = new RestTemplate();
            HttpHeaders headers = new HttpHeaders();
            headers.set("Content-Type", "application/json");
            UriComponentsBuilder builder = UriComponentsBuilder.fromHttpUrl(url)
                    .queryParam("jobName", "74_" + maerskOrderDetail.getOrderId() + "_book")
                    .queryParam("username", newAccount)
                    .queryParam("password", newPassword)
                    .queryParam("detailsId", String.valueOf(maerskOrderDetail.getId()));

            HttpEntity<String> entity = new HttpEntity<>(headers);
            ResponseEntity<String> response = restTemplate.exchange(builder.toUriString(), HttpMethod.GET, entity, String.class);

            if (response.getStatusCode().is2xxSuccessful()) {
                log.info("请求成功: {}", response.getBody());
            } else {
                log.error("请求失败: {}", response.getStatusCode());
            }
        }
        String baseCommand= originCommand+" --Akamai={AkamaiKey}";
        baseCommand=baseCommand.replace("{AkamaiKey}","prepareCoriIdAkamai:"+maerskOrderDetail.getId());
        if (oldCorid != null && !oldCorid.isEmpty()) {
            baseCommand = baseCommand.replace("{old}", oldCorid);
        }
        log.info("corid命令:{}",baseCommand);
        ProcessBuilder processBuilder = new ProcessBuilder("bash", "-c", baseCommand);
        Process process = processBuilder.start();
        log.info("开始获取coriId...", baseCommand);
        boolean finished = process.waitFor(21, java.util.concurrent.TimeUnit.SECONDS);
        if (!finished) {
            //摧毁线程+更新数据库
            log.info("{}:coriId脚本第执行超时失败",maerskOrderDetail.getId());
            process.destroy(); // kill the process if it's not finished within the timeout
        }else {
            log.info("coriId命令执行完毕", Thread.currentThread().getName());
            Long expire = redisTemplate2.getExpire(currentKey);
            log.info("redisKey:{}",currentKey);
            log.info("expire:{}",expire);
            if (expire>=160) {
                log.info("{}成功生成or替换corid", maerskOrderDetail.getId());
                redisTemplate2.opsForValue().set(oldKey, currentCorid,7, TimeUnit.DAYS);
                redisTemplate3.opsForValue().increment(todayCoridSuccessKey);
            }else {
                log.info("{}生成corid替換失败", maerskOrderDetail.getId());
            }
        }
    }

    private List<String> getSensor() {
        // AkamaiPostEntity 对象的创建和设置移到方法外部
        AkamaiPostEntity akamaiPostEntity = createAkamaiPostEntity();
        String url = "http://localhost:8888/abck";
        HttpHeaders headers = new HttpHeaders();
        headers.set("Content-Type", "application/json");
        Map<String, Object> body = createRequestBody(akamaiPostEntity);
        RestTemplate restTemplate = new RestTemplate();
        HttpEntity<Map<String, Object>> requestEntity = new HttpEntity<>(body, headers);
        ResponseEntity<String> response = restTemplate.exchange(url, HttpMethod.POST, requestEntity, String.class);
        if (response.getStatusCode().is2xxSuccessful()) {
            JSONObject jsonObject = JSON.parseObject(response.getBody());
            String data = jsonObject.getString("data");
            if (!"0".equals(data)) {
                String[] pairs = data.split("; ");
                String abck = "";
                String bmsz = "";
                for (String pair : pairs) {
                    int index = pair.indexOf("=");
                    if (index != -1) {
                        String key = pair.substring(0, index).trim();
                        String value = pair.substring(index + 1);
                        if (key.equals("_abck")) {
                            abck = value;
                        } else if (key.equals("bm_sz")) {
                            bmsz = value;
                        }
                    }
                }
                // 并行处理
                String finalAbck = abck;
                String finalBmsz = bmsz;
                return IntStream.range(0, 10).parallel()
                        .mapToObj(i -> getAkamaiTelemetry(finalAbck, finalBmsz))
                        .filter(Objects::nonNull)
                        .collect(Collectors.toList());
            } else {
                throw new RuntimeException("Failed to get sensor data login");
            }
        }
        return null;
    }

    private AkamaiPostEntity createAkamaiPostEntity() {
        AkamaiPostEntity akamaiPostEntity = new AkamaiPostEntity();
        akamaiPostEntity.setIsPost(true);
        akamaiPostEntity.setAppid("6ht4s1zivw1wpwg8yxvp3vf0smuk8bw3");
        akamaiPostEntity.setJsUrl("https://accounts.maersk.com/GVghvJCwU925M/lf2fEht7H6/a3pg/3aiibXri5E/YyZNWVcPAQ/MT8W/LyNQWwM");
        akamaiPostEntity.setSuccFlag("~0~");
        // 随机取 100-131 作为第一个值 100.0.0.0~131.0.0.0
        int randomNumber = 100 + new Random().nextInt(32);
        akamaiPostEntity.setUaVersion(randomNumber + ".0.0.0");
        return akamaiPostEntity;
    }

    private Map<String, Object> createRequestBody(AkamaiPostEntity akamaiPostEntity) {
        Map<String, Object> body = new HashMap<>();
        body.put("appid", akamaiPostEntity.getAppid());
        body.put("jsUrl", akamaiPostEntity.getJsUrl());
        body.put("succFlag", akamaiPostEntity.getSuccFlag());
        body.put("isPost", akamaiPostEntity.getIsPost());
        body.put("uaVersion", akamaiPostEntity.getUaVersion());
        return body;
    }

    private String getAkamaiTelemetry(String abck, String bmsz) {
        String sensorData = getSensorData(abck, bmsz);
        if (sensorData != null && !sensorData.isEmpty()) {
            String abckPart = abck.split("~")[0];
            String bmszEncoded = Base64.getEncoder().encodeToString(bmsz.getBytes());
            String sensorDataEncoded = Base64.getEncoder().encodeToString(sensorData.getBytes());
            return "a=" + abckPart + "&&&e=" + bmszEncoded + "&&&sensor_data=" + sensorDataEncoded;
        }
        return null;
    }
    private String getSensorData(String abck, String bmsz) {
        RestTemplate restTemplate = new RestTemplate();
        HttpHeaders headers = new HttpHeaders();
        headers.set("Content-Type", "application/json");
        Map<String, String> body = new HashMap<>();
        body.put("appid", "6ht4s1zivw1wpwg8yxvp3vf0smuk8bw3");
        //body.put("siteUrl", "https://www.maersk.com.cn/lSdltIbecDiB/bQ0Eti4kX4/Tv/YciYmNaNaVpOX3/FTgSUDs/LUY4UXk/1AGY");
        body.put("siteUrl", "https://accounts.maersk.com/GVghvJCwU925M/lf2fEht7H6/a3pg/3aiibXri5E/YyZNWVcPAQ/MT8W/LyNQWwM");
        body.put("abck", abck);
        body.put("bmsz", bmsz);
        // 随机取 100-131 作为第一个值 100.0.0.0~131.0.0.0
        int randomNumber = 100 + new Random().nextInt(32);
        body.put("uaVersion", randomNumber + ".0.0.0");
        HttpEntity<String> entity = new HttpEntity<>(JSON.toJSONString(body), headers);
        try {
            ResponseEntity<String> response = restTemplate.exchange("http://api-inter.zjdanli.com/akamai/v2/sensorData", HttpMethod.POST, entity, String.class);
            JSONObject jsonObject = JSON.parseObject(response.getBody());
            return jsonObject.getString("sensorData");
        } catch (Exception e) {
            // log.error(tid + "Failed to getSensorData catch error: " + e);
            return "";
        }
    }
}

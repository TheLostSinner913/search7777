package com.maersk.akamai;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.maersk.monitor.AkamaiPostEntity;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.ResponseEntity;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestTemplate;

import java.util.*;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

@Slf4j
@Component
public class AkamaiNOProxy {
    private static RestTemplate restTemplate;

    public AkamaiNOProxy(@Qualifier("abckRestTemplate") RestTemplate restTemplate) {
        AkamaiNOProxy.restTemplate = restTemplate;
    }

    private static RestTemplate getRestTemplate() {
        if (restTemplate == null) {
            log.error("RestTemplate 尚未注入，当前将无法发起 genSensor 请求，请检查 Spring Bean 初始化顺序");
            throw new IllegalStateException("RestTemplate 尚未注入");
        }
        return restTemplate;
    }

    public static List<String> getSensor() {
        // AkamaiPostEntity 对象的创建和设置移到方法外部
        AkamaiPostEntity akamaiPostEntity = createAkamaiPostEntity();
        String url = "http://localhost:8888/abck";
        HttpHeaders headers = new HttpHeaders();
        headers.set("Content-Type", "application/json");
        Map<String, Object> body = createRequestBody(akamaiPostEntity);
        HttpEntity<Map<String, Object>> requestEntity = new HttpEntity<>(body, headers);
        log.info("准备请求本地进行生成akamai,requestEntity:{}", requestEntity);
        ResponseEntity<String> response = getRestTemplate().exchange(url, HttpMethod.POST, requestEntity, String.class);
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
                return IntStream.range(0, 80).parallel()
                        .mapToObj(i -> getAkamaiTelemetry(finalAbck, finalBmsz))
                        .filter(Objects::nonNull)
                        .collect(Collectors.toList());
            } else {
                log.error(response.getBody());
                throw new RuntimeException("Failed to get sensor data login");
            }
        }else {
            log.error(response.getBody());
        }
        return null;
    }

    /**
     * 生成 telemetry 并通过回调逐条输出，避免等待全部生成完成才返回导致超时丢失。
     * 说明：该方法内部仍然并行生成（与 getSensor 行为一致），但会在每条 telemetry 生成后立即回调。
     */
    public static void getSensorAndConsume(int count, Consumer<String> telemetryConsumer) {
        if (telemetryConsumer == null) {
            throw new IllegalArgumentException("telemetryConsumer 不能为空");
        }
        if (count <= 0) {
            return;
        }

        AkamaiPostEntity akamaiPostEntity = createAkamaiPostEntity();
        String url = "http://localhost:8888/abck";
        HttpHeaders headers = new HttpHeaders();
        headers.set("Content-Type", "application/json");
        Map<String, Object> body = createRequestBody(akamaiPostEntity);
        HttpEntity<Map<String, Object>> requestEntity = new HttpEntity<>(body, headers);

        log.info("准备请求本地进行生成akamai(consume模式),requestEntity:{}", requestEntity);
        ResponseEntity<String> response = getRestTemplate().exchange(url, HttpMethod.POST, requestEntity, String.class);
        if (!response.getStatusCode().is2xxSuccessful()) {
            log.error(response.getBody());
            return;
        }

        JSONObject jsonObject = JSON.parseObject(response.getBody());
        String data = jsonObject.getString("data");
        if ("0".equals(data)) {
            log.error(response.getBody());
            throw new RuntimeException("Failed to get sensor data login");
        }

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

        String finalAbck = abck;
        String finalBmsz = bmsz;
        IntStream.range(0, count).parallel().forEach(i -> {
            if (Thread.currentThread().isInterrupted()) {
                return;
            }
            String telemetry = getAkamaiTelemetry(finalAbck, finalBmsz);
            if (telemetry != null) {
                try {
                    telemetryConsumer.accept(telemetry);
                } catch (Exception e) {
                    log.error("telemetryConsumer 处理 telemetry 时发生异常", e);
                }
            }
        });
    }
    public static List<String> getSensor2() {
        // AkamaiPostEntity 对象的创建和设置移到方法外部
        AkamaiPostEntity akamaiPostEntity = createAkamaiPostEntity();
        String url = "http://172.28.16.71:8888/abck";
        HttpHeaders headers = new HttpHeaders();
        headers.set("Content-Type", "application/json");
        Map<String, Object> body = createRequestBody(akamaiPostEntity);
        HttpEntity<Map<String, Object>> requestEntity = new HttpEntity<>(body, headers);
        log.info("准备请求本地进行生成akamai,requestEntity:{}", requestEntity);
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
                return IntStream.range(0, 80).parallel()
                        .mapToObj(i -> getAkamaiTelemetry(finalAbck, finalBmsz))
                        .filter(Objects::nonNull)
                        .collect(Collectors.toList());
            } else {
                log.error(response.getBody());
                throw new RuntimeException("Failed to get sensor data login");
            }
        }else {
            log.error(response.getBody());
        }
        return null;
    }

    private static AkamaiPostEntity createAkamaiPostEntity() {
        AkamaiPostEntity akamaiPostEntity = new AkamaiPostEntity();
        akamaiPostEntity.setIsPost(true);
        akamaiPostEntity.setAppid("6ht4s1zivw1wpwg8yxvp3vf0smuk8bw3");
        //akamaiPostEntity.setJsUrl("https://maersk.com.cn/GVghvJCwU925M/lf2fEht7H6/a3pg/3aiibXri5E/YyZNWVcPAQ/MT8W/LyNQWwM");
        akamaiPostEntity.setJsUrl("https://www.maersk.com.cn/lSdltIbecDiB/bQ0Eti4kX4/Tv/YciYmNaNaVpOX3/FTgSUDs/LUY4UXk/1AGY");//中国域名
        akamaiPostEntity.setSuccFlag("~0~");
        // 随机取 138 作为第一个值 138.0.0.0
        int randomNumber = 108 + new Random().nextInt(32);
        akamaiPostEntity.setUaVersion(randomNumber + ".0.0.0");
        return akamaiPostEntity;
    }

    private static Map<String, Object> createRequestBody(AkamaiPostEntity akamaiPostEntity) {
        Map<String, Object> body = new HashMap<>();
        body.put("appid", akamaiPostEntity.getAppid());
        body.put("jsUrl", akamaiPostEntity.getJsUrl());
        body.put("succFlag", akamaiPostEntity.getSuccFlag());
        body.put("isPost", akamaiPostEntity.getIsPost());
        body.put("uaVersion", akamaiPostEntity.getUaVersion());
        return body;
    }

    private static String getAkamaiTelemetry(String abck, String bmsz) {
        String sensorData = getSensorData(abck, bmsz);
        if (sensorData != null && !sensorData.isEmpty()) {
            String abckPart = abck.split("~")[0];
            String bmszEncoded = Base64.getEncoder().encodeToString(bmsz.getBytes());
            String sensorDataEncoded = Base64.getEncoder().encodeToString(sensorData.getBytes());
            return "a=" + abckPart + "&&&e=" + bmszEncoded + "&&&sensor_data=" + sensorDataEncoded;
        }
        return null;
    }
    private static String getSensorData(String abck, String bmsz) {
        HttpHeaders headers = new HttpHeaders();
        headers.set("Content-Type", "application/json");
        Map<String, String> body = new HashMap<>();
        body.put("appid", "6ht4s1zivw1wpwg8yxvp3vf0smuk8bw3");
        body.put("siteUrl", "https://www.maersk.com.cn/lSdltIbecDiB/bQ0Eti4kX4/Tv/YciYmNaNaVpOX3/FTgSUDs/LUY4UXk/1AGY");
        //body.put("siteUrl", "https://accounts.maersk.com/GVghvJCwU925M/lf2fEht7H6/a3pg/3aiibXri5E/YyZNWVcPAQ/MT8W/LyNQWwM");
        body.put("abck", abck);
        body.put("bmsz", bmsz);
        // 随机取 138 作为第一个值 138.0.0.0
        int randomNumber = 108 + new Random().nextInt(32);
        body.put("uaVersion", randomNumber + ".0.0.0");
        HttpEntity<String> entity = new HttpEntity<>(JSON.toJSONString(body), headers);
        try {
            ResponseEntity<String> response = getRestTemplate().exchange("http://api-usa.zjdanli.com/akamai/v2/sensorData", HttpMethod.POST, entity, String.class);
            JSONObject jsonObject = JSON.parseObject(response.getBody());
            return jsonObject.getString("sensorData");
        } catch (Exception e) {
            // log.error(tid + "Failed to getSensorData catch error: " + e);
            return "";
        }
    }
}

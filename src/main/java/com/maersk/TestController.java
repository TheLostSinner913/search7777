package com.maersk;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.maersk.powerJob.PowerJobUtils;
import org.springframework.amqp.AmqpException;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessagePostProcessor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.client.RestTemplate;

@RestController
public class TestController {

    @Autowired
    @Qualifier("redisTemplate2")
    private RedisTemplate<Object, Object> redisTemplate2;
    @GetMapping("/testC")
    public String testC() {
        boolean testJob = PowerJobUtils.testC("testJob", "74", "", 3L, "1000", "com.xuncang.processor.TestProcessor", 0);
        if (testJob) {
            return "测试任务创建成功";
        } else {
            return "测试任务创建失败";
        }
    }


    @GetMapping("/testMaerskDeregister")
    public String testMaerskDeregister(String username, String offices) {
        try {

            String redisKey = "msk_" + username;
            String userInfoJson = (String) redisTemplate2.opsForValue().get(redisKey);

            if (userInfoJson == null || userInfoJson.isEmpty()) {
                return "错误: 未找到用户 " + username + " 的认证信息";
            }

            // 解析JSON获取authorization
            JSONObject userInfo = JSON.parseObject(userInfoJson);
            String bearerToken = userInfo.getString("authorization");

            if (bearerToken == null || bearerToken.isEmpty()) {
                return "错误: 用户 " + username + " 的认证信息中未找到authorization";
            }

            String url = "https://api.maersk.com/customer-identity/admin/secure/endpoint/deregister-brand?_action=deregister";
            HttpHeaders headers = new HttpHeaders();
            headers.set("accept", "*/*");
            headers.set("accept-language", "zh-CN,zh;q=0.9");
            headers.set("authorization", "Bearer " + bearerToken);
            headers.set("cache-control", "no-cache");
            headers.set("consumer-key", "3DdeEliEF5DNGXnatXABTnJGAXw2eD36");
            headers.setContentType(MediaType.APPLICATION_JSON);
            headers.set("priority", "u=1, i");
            headers.set("sec-ch-ua", "\"Not)A;Brand\";v=\"8\", \"Chromium\";v=\"138\", \"Microsoft Edge\";v=\"138\"");
            headers.set("sec-ch-ua-mobile", "?0");
            headers.set("sec-ch-ua-platform", "\"Windows\"");
            headers.set("sec-fetch-dest", "empty");
            headers.set("sec-fetch-mode", "cors");
            headers.set("sec-fetch-site", "cross-site");
            headers.set("Referer", "https://www.maersk.com.cn/");

            String requestBody = "{\"userName\":\"" + username + "\",\"carriers\":\"MAEU\",\"offices\":\"" + offices + "\"}";

            // 打印调试信息
            System.out.println("Redis Key: " + redisKey);
            System.out.println("Bearer Token长度: " + bearerToken.length());
            System.out.println("请求用户名: " + username);
            System.out.println("请求offices: " + offices);

            HttpEntity<String> request = new HttpEntity<>(requestBody, headers);
            RestTemplate restTemplate = new RestTemplate();

            ResponseEntity<String> response = restTemplate.postForEntity(url, request, String.class);

            System.out.println("马士基API调用成功，状态码: " + response.getStatusCode());
            System.out.println("响应内容: " + response.getBody());

            return "调用成功: " + response.getBody();

        } catch (Exception e) {
            System.err.println("马士基API调用失败: " + e.getMessage());
            e.printStackTrace();
            return "调用失败: " + e.getMessage();
        }
    }
}

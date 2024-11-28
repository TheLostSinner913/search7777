package com.maersk.xxlJob;

import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.maersk.utils.SpringContextUtil;
import org.springframework.http.*;
import org.springframework.stereotype.Component;
import org.springframework.util.LinkedMultiValueMap;
import org.springframework.util.MultiValueMap;
import org.springframework.web.client.RestTemplate;

import java.util.List;

@Component
public class XxlJobUtils {
    private static final String adminAddresses = "http://43.157.29.126:8080/xxl-job-admin";
    public static Integer createXxlJob(String groupId, String jobName, String author, String executorHandler,String frequency,String jobDataMap) {
        RestTemplate restTemplate = SpringContextUtil.getBean(RestTemplate.class);
        MultiValueMap<String, String> formData = new LinkedMultiValueMap<>();
        formData.add("jobGroup", groupId); // 替换为实际任务组 ID 每一个执行器组可以对应多个执行器作为集群
        formData.add("jobDesc", jobName);   // 任务名
        formData.add("author", author);     // 负责人
        formData.add("alarmEmail", "");  // 报警邮件
        formData.add("scheduleType", "FIX_RATE"); // 执行器频率模式  秒
        formData.add("scheduleConf", frequency);    // 执行器频率值
        formData.add("misfireStrategy", "DO_NOTHING"); // 调度过期策略
        formData.add("executorRouteStrategy", "FIRST"); // 执行器路由策略
        formData.add("executorHandler", executorHandler); // 执行器任务handler 可以1绑1 多绑1
        formData.add("executorParam", jobDataMap); // 类似于jobDataMap 携带参数
        formData.add("executorBlockStrategy", "SERIAL_EXECUTION"); // 阻塞处理策略
        formData.add("executorTimeout", "10"); // 执行器超时时间
        formData.add("executorFailRetryCount", "2"); // 失败重试次数
        formData.add("glueType", "BEAN"); // 执行器类型 默认给BEAN
        formData.add("glueRemark", "GLUE代码初始化");
        formData.add("triggerStatus", "1");
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_FORM_URLENCODED);

        String cookie = loginAndGetCookie(); // 获取登录 Cookie
        headers.add("Cookie", cookie);

        HttpEntity<MultiValueMap<String, String>> entity = new HttpEntity<>(formData, headers);

        ResponseEntity<String> response = restTemplate.exchange(
                adminAddresses + "/jobinfo/add", // 替换为实际 XXL-Job 接口地址
                HttpMethod.POST,
                entity,
                String.class
        );

        if (response.getStatusCode().is2xxSuccessful()) {
            System.out.println("Job created successfully: " + formData.getFirst("jobDesc"));
            return 1;
        } else {
            System.out.println("Failed to create job: " + response.getBody());
            return 0;
        }
    }
    /**
     * 用于重定向到登录页面并获取 Cookie
     * @return java.lang.String
     * @author 刘东钦
     * @create 2024/11/26,下午2:05
     *
     **/
    public static String loginAndGetCookie() {
        String loginUrl = adminAddresses + "/login";
        RestTemplate restTemplate = SpringContextUtil.getBean(RestTemplate.class);
        // 登录参数
        MultiValueMap<String, String> loginParams = new LinkedMultiValueMap<>();
        loginParams.add("userName", "admin"); // 替换为实际用户名
        loginParams.add("password", "123456"); // 替换为实际密码

        // 设置请求头
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_FORM_URLENCODED);

        HttpEntity<MultiValueMap<String, String>> entity = new HttpEntity<>(loginParams, headers);

        // 发起 POST 请求
        ResponseEntity<String> response = restTemplate.exchange(
                loginUrl,
                HttpMethod.POST,
                entity,
                String.class
        );

        // 提取 Cookie
        List<String> cookies = response.getHeaders().get("Set-Cookie");
        if (cookies != null && !cookies.isEmpty()) {
            return String.join(";", cookies); // 返回拼接后的 Cookie 字符串
        } else {
            throw new RuntimeException("Failed to get login cookie");
        }
    }
}

package com.maersk.controller;


import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.maersk.domain.JobInfo;
import com.maersk.powerJob.PowerJobUtils;
import com.maersk.service.impl.JobInfoServiceImpl;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import tech.powerjob.client.PowerJobClient;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.*;
import org.springframework.util.LinkedMultiValueMap;
import org.springframework.util.MultiValueMap;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.client.RestTemplate;
import tech.powerjob.common.response.JobInfoDTO;
import tech.powerjob.common.response.ResultDTO;

import javax.annotation.PostConstruct;
import java.util.Collections;
import java.util.List;

@RestController
@Slf4j
public class MyTestController {
    @Autowired
    private RestTemplate restTemplate;

    @Value("${powerjob.worker.server-address}")
    private String serverAddress;

    @Value("${powerjob.worker.app-name}")
    private String appName;

    private PowerJobClient powerJobClient;

    @Autowired
    private JobInfoServiceImpl jobInfoService;

    @PostConstruct
    public void init() {
        powerJobClient = new PowerJobClient(Collections.singletonList(serverAddress),appName,"123456");
    }
    private final String adminAddresses = "http://43.157.29.126:8080/xxl-job-admin";

    @GetMapping("/disableJob")
    public Object disableJob() {
        ResultDTO<Void> result = powerJobClient.disableJob(1L);
        return result;
    }
    @GetMapping("/enableJob")
    public Object enableJob() {
        ResultDTO<Void> result = powerJobClient.enableJob(1L);
        return result;
    }
    @GetMapping("/fetch")
    public Object fetch() {
        JobInfo one = jobInfoService.getOne(Wrappers.<JobInfo>lambdaQuery().eq(JobInfo::getJobName, "测试").eq(JobInfo::getAppId, 1L));
        ResultDTO<JobInfoDTO> jobInfoDTOResultDTO = powerJobClient.fetchJob(one.getId());
        return jobInfoDTOResultDTO.getData();
    }
    @GetMapping("/createJob")
    public Object createJob(){
        log.info("createJob method called");
        boolean job = PowerJobUtils.createJob("测试", "74", "", 1L, "10000", "com.maersk.powerJob.MyTaskProcessor", 10000L, 0);
        return job;
    }
    public String loginAndGetCookie() {
        String loginUrl = adminAddresses + "/login";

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

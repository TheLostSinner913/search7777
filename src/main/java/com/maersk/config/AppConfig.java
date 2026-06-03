package com.maersk.config;

import com.maersk.utils.MyUtils;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.http.client.HttpComponentsClientHttpRequestFactory;
import org.springframework.web.client.RestTemplate;

@Configuration
public class AppConfig {

    @Bean
    public String myIp() {
        return MyUtils.getIp();
    }

    @Bean
    @Primary
    public RestTemplate restTemplate() {
        HttpComponentsClientHttpRequestFactory factory = new HttpComponentsClientHttpRequestFactory();
        factory.setConnectTimeout(8000); // 8 seconds connection timeout
        factory.setReadTimeout(8000); // 8 seconds read timeout
        return new RestTemplate(factory);
    }

    @Bean
    public RestTemplate abckRestTemplate() {
        HttpComponentsClientHttpRequestFactory factory = new HttpComponentsClientHttpRequestFactory();
        factory.setConnectTimeout(8000); // 8 seconds connection timeout
        factory.setReadTimeout(15000); // 15 seconds read timeout
        return new RestTemplate(factory);
    }
}

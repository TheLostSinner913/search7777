package com.maersk.config;

import org.springframework.amqp.rabbit.config.RetryInterceptorBuilder;
import org.springframework.amqp.rabbit.connection.CachingConnectionFactory;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.rabbit.retry.RejectAndDontRequeueRecoverer;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.retry.interceptor.RetryOperationsInterceptor;
import org.springframework.retry.policy.SimpleRetryPolicy;
import org.springframework.retry.support.RetryTemplate;

@Configuration
public class RabbitMQConfig {
    @Bean
    @Primary
    public ConnectionFactory rabbitmq1ConnectionFactory() {
        CachingConnectionFactory connectionFactory = new CachingConnectionFactory();
        connectionFactory.setHost("43.157.29.126");
        connectionFactory.setPort(5672);
        connectionFactory.setUsername("quanji");
        connectionFactory.setPassword("just4swiftbooking");
        return connectionFactory;
    }

    @Bean
    public ConnectionFactory rabbitmq2ConnectionFactory() {
        CachingConnectionFactory connectionFactory = new CachingConnectionFactory();
        connectionFactory.setHost("106.54.218.252");
        connectionFactory.setPort(5672);
        connectionFactory.setUsername("quanji");
        connectionFactory.setPassword("just4swiftbooking");
        return connectionFactory;
    }

    @Bean
    @Primary
    public RabbitTemplate rabbitTemplate1(@Qualifier("rabbitmq1ConnectionFactory") ConnectionFactory connectionFactory) {
        return new RabbitTemplate(connectionFactory);
    }

    @Bean(name = "rabbitTemplate2")
    public RabbitTemplate rabbitTemplate2(@Qualifier("rabbitmq2ConnectionFactory") ConnectionFactory connectionFactory) {
        return new RabbitTemplate(connectionFactory);
    }
    @Bean
    public RetryTemplate retryTemplate() {
        RetryTemplate retryTemplate = new RetryTemplate();
        SimpleRetryPolicy retryPolicy = new SimpleRetryPolicy();
        retryPolicy.setMaxAttempts(3); // 设置最大重试次数为3次
        retryTemplate.setRetryPolicy(retryPolicy);
        return retryTemplate;
    }

    @Bean
    public RetryOperationsInterceptor retryOperationsInterceptor() {
        return RetryInterceptorBuilder.stateless()
                .retryOperations(retryTemplate())
                .recoverer(new RejectAndDontRequeueRecoverer())
                .build();
    }
}

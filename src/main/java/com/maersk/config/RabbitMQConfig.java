package com.maersk.config;

import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.CustomExchange;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.rabbit.config.RetryInterceptorBuilder;
import org.springframework.amqp.rabbit.connection.CachingConnectionFactory;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.rabbit.retry.RejectAndDontRequeueRecoverer;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.retry.interceptor.RetryOperationsInterceptor;
import org.springframework.retry.policy.SimpleRetryPolicy;
import org.springframework.retry.support.RetryTemplate;

import java.util.HashMap;
import java.util.Map;

@Configuration
public class RabbitMQConfig {
    private static final String DELAYED_EXCHANGE = "delayedExchange";
    private static final String WS_MONITOR_V2_QUEUE = "wsMonitorV2";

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
        connectionFactory.setHost("101.34.253.208");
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

    @Bean(name = "rabbitAdmin2")
    public RabbitAdmin rabbitAdmin2(@Qualifier("rabbitmq2ConnectionFactory") ConnectionFactory connectionFactory) {
        RabbitAdmin rabbitAdmin = new RabbitAdmin(connectionFactory);
        rabbitAdmin.setAutoStartup(true);
        return rabbitAdmin;
    }

    @Bean
    public CustomExchange delayedExchange(@Qualifier("rabbitAdmin2") RabbitAdmin rabbitAdmin) {
        Map<String, Object> args = new HashMap<>();
        args.put("x-delayed-type", "direct");
        CustomExchange exchange = new CustomExchange(DELAYED_EXCHANGE, "x-delayed-message", true, false, args);
        exchange.setAdminsThatShouldDeclare(rabbitAdmin);
        return exchange;
    }

    @Bean
    public Queue wsMonitorV2Queue(@Qualifier("rabbitAdmin2") RabbitAdmin rabbitAdmin) {
        Queue queue = new Queue(WS_MONITOR_V2_QUEUE, true);
        queue.setAdminsThatShouldDeclare(rabbitAdmin);
        return queue;
    }

    @Bean
    public Binding wsMonitorV2Binding(Queue wsMonitorV2Queue, CustomExchange delayedExchange,
                                      @Qualifier("rabbitAdmin2") RabbitAdmin rabbitAdmin) {
        Binding binding = new Binding(WS_MONITOR_V2_QUEUE, Binding.DestinationType.QUEUE,
                DELAYED_EXCHANGE, WS_MONITOR_V2_QUEUE, null);
        binding.setAdminsThatShouldDeclare(rabbitAdmin);
        return binding;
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

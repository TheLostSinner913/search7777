package com.maersk.rabbitMQ;

import com.maersk.service.impl.SearchResultMonitorService;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

@Slf4j
@Component
public class SearchResultMonitorListener {

    @Autowired
    private SearchResultMonitorService searchResultMonitorService;

    @RabbitListener(queues = "receiveSearchResultQueue")
    public void receiveSearchResultMonitor(String message) {
        try {
            log.info("收到搜索监控结果消息，开始处理");
            searchResultMonitorService.handleMessage(message);
            log.info("搜索监控结果消息处理完成");
        } catch (Exception e) {
            try {
                searchResultMonitorService.recordParseError();
            } catch (Exception redisException) {
                log.error("记录搜索监控异常统计失败: {}", redisException.getMessage(), redisException);
            }
            log.error("处理搜索监控结果消息失败: {}", e.getMessage(), e);
            throw e;
        }
    }
}

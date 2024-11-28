package com.maersk.powerJob;

import tech.powerjob.worker.core.processor.ProcessResult;
import tech.powerjob.worker.core.processor.TaskContext;
import tech.powerjob.worker.core.processor.sdk.BasicProcessor;
import tech.powerjob.worker.log.OmsLogger;
import org.springframework.stereotype.Component;

@Component
public class MyTaskProcessor implements BasicProcessor {

    @Override
    public ProcessResult process(TaskContext context) throws Exception {
        System.out.println("开始执行任务");
        OmsLogger omsLogger = context.getOmsLogger();
        omsLogger.info("Start processing task...");

        // 任务处理逻辑
        String jobParam = context.getJobParams();
        omsLogger.info("Job parameter: {}", jobParam);

        // 模拟任务处理
        Thread.sleep(5000);

        omsLogger.info("Task completed.");
        return new ProcessResult(true, "Task completed successfully.");
    }
}

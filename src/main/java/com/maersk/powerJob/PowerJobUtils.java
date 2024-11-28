package com.maersk.powerJob;

import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.maersk.domain.CarrierSearchMax;
import com.maersk.domain.JobInfo;
import com.maersk.rabbitMQ.MaerskSpeedSearchJob2;
import com.maersk.service.impl.JobInfoServiceImpl;
import com.maersk.utils.SpringContextUtil;
import org.apache.poi.ss.formula.functions.T;
import org.quartz.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.BeanUtils;
import org.springframework.web.client.RestTemplate;
import scala.concurrent.impl.FutureConvertersImpl;
import tech.powerjob.client.PowerJobClient;
import tech.powerjob.common.enums.*;
import tech.powerjob.common.request.http.SaveJobInfoRequest;
import tech.powerjob.common.response.JobInfoDTO;
import tech.powerjob.common.response.ResultDTO;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import javax.annotation.PostConstruct;
import java.util.Collections;

@Component
public class PowerJobUtils {

    private static final Logger log = LoggerFactory.getLogger(PowerJobUtils.class);
    @Value("${powerjob.worker.server-address}")
    private String serverAddress;

    @Value("${powerjob.worker.app-name}")
    private String appName;

    public static PowerJobClient powerJobClient;

    @PostConstruct
    public void init() {
        powerJobClient = new PowerJobClient(Collections.singletonList(serverAddress), appName, "123456");
    }

    public void createCronJob() {
        ResultDTO<Void> result = powerJobClient.deleteJob(1L);
        if (result.isSuccess()) {
            System.out.println("Job created successfully with ID: " + result.getData());
        } else {
            System.err.println("Failed to create job: " + result.getMessage());
        }
    }

    /**
     * 禁用任务
     *
     * @param jobId
     * @return boolean
     * @author 刘东钦
     * @create 2024/11/27,下午2:15
     **/
    public static boolean disableJob(Long jobId) {
        PowerJobClient powerJobClient1 = powerJobClient;
        ResultDTO<Void> voidResultDTO = powerJobClient1.disableJob(jobId);
        return voidResultDTO.isSuccess();
    }

    /**
     * 启用任务
     *
     * @param jobId
     * @return boolean
     * @author 刘东钦
     * @create 2024/11/27,下午2:16
     **/
    public static boolean enableJob(Long jobId) {
        PowerJobClient powerJobClient1 = powerJobClient;
        ResultDTO<Void> voidResultDTO = powerJobClient1.enableJob(jobId);
        return voidResultDTO.isSuccess();
    }

    /**
     * 删除任务
     *
     * @param jobId
     * @return boolean
     * @author 刘东钦
     * @create 2024/11/27,下午2:16
     **/
    public static boolean deleteJob(Long jobId) {
        PowerJobClient powerJobClient1 = powerJobClient;
        ResultDTO<Void> voidResultDTO = powerJobClient1.deleteJob(jobId);
        return voidResultDTO.isSuccess();
    }

    /**
     * 创建定时任务
     *
     * @param jobName     任务名称
     * @param teamId      团队id
     * @param params      参数
     * @param appId       应用id
     * @param frequency   频率毫秒
     * @param processInfo 包名
     * @param timeLimit   任务超时时间
     * @param retry       重试次数
     * @return boolean
     * @author 刘东钦
     * @create 2024/11/27,下午2:41
     **/
    public static boolean createJob(String jobName, String teamId, String params, Long appId, String frequency, String processInfo, Long timeLimit, Integer retry) {
        SaveJobInfoRequest request = new SaveJobInfoRequest();
        request.setJobName(jobName);
        request.setJobDescription(teamId);
        request.setJobParams(params);
        request.setAppId(appId);
        request.setConcurrency(100);
        request.setTimeExpressionType(TimeExpressionType.FIXED_RATE);  //固定延迟毫秒
        request.setTimeExpression(frequency);
        request.setProcessorInfo(processInfo);
        request.setProcessorType(ProcessorType.BUILT_IN);
        request.setInstanceRetryNum(0);
        request.setInstanceTimeLimit(timeLimit);
        request.setTaskRetryNum(retry);
        request.setMinCpuCores(0);     //最小CPU限制
        request.setMinMemorySpace(0);  //最小内存限制
        request.setMinDiskSpace(0);    //最小磁盘限制
        request.setMaxWorkerCount(0);
        request.setDispatchStrategy(DispatchStrategy.HEALTH_FIRST);
        request.setExecuteType(ExecuteType.STANDALONE);
        request.setEnable(true);
        PowerJobClient powerJobClient1 = powerJobClient;
        ResultDTO<Long> longResultDTO = powerJobClient1.saveJob(request);
        log.info("创建任务被调用");
        return longResultDTO.isSuccess();
    }

    public static boolean updateJob(String jobName, Long appId, String frequency) {
        JobInfoServiceImpl jobInfoService = SpringContextUtil.getBean(JobInfoServiceImpl.class);
        JobInfo one = jobInfoService.getOne(Wrappers.<JobInfo>lambdaQuery().eq(JobInfo::getJobName, jobName).eq(JobInfo::getAppId, appId).eq(JobInfo::getStatus, 1));
        if (one == null) {
            log.warn("任务不存在");
            return false;
        }
        PowerJobClient powerJobClient1 = powerJobClient;
        ResultDTO<JobInfoDTO> jobInfoDTOResultDTO = powerJobClient1.fetchJob(one.getId());
        JobInfoDTO data = jobInfoDTOResultDTO.getData();
        data.setTimeExpression(frequency);
        SaveJobInfoRequest request = new SaveJobInfoRequest();
        request.setJobName(jobName);
        request.setJobDescription(String.valueOf(data.getAppId()));
        request.setJobParams(data.getJobParams());
        request.setAppId(appId);
        request.setTimeExpressionType(TimeExpressionType.FIXED_RATE);  //固定延迟毫秒
        request.setConcurrency(100);
        request.setTimeExpression(frequency);
        request.setProcessorInfo(data.getProcessorInfo());
        request.setProcessorType(ProcessorType.BUILT_IN);
        request.setTaskRetryNum(0);
        request.setInstanceTimeLimit(data.getInstanceTimeLimit());
        request.setInstanceRetryNum(0);
        request.setMinCpuCores(0);     //最小CPU限制
        request.setMinMemorySpace(0);  //最小内存限制
        request.setMinDiskSpace(0);    //最小磁盘限制
        request.setDesignatedWorkers(data.getDesignatedWorkers());
        request.setMaxWorkerCount(0);
        request.setDispatchStrategy(DispatchStrategy.HEALTH_FIRST);
        request.setExecuteType(ExecuteType.STANDALONE);
        request.setEnable(true);
        return powerJobClient1.saveJob(request).isSuccess();
    }

    /**
     * 是否存在任务
     *
     * @param jobName
     * @param teamId
     * @return boolean
     * @author 刘东钦
     * @create 2024/11/27,下午3:58
     **/
    public static JobInfo isJobWithNamePresent(String jobName, String teamId) {
        JobInfoServiceImpl jobInfoService = SpringContextUtil.getBean(JobInfoServiceImpl.class);
        return jobInfoService.getOne(Wrappers.<JobInfo>lambdaQuery().eq(JobInfo::getJobName, jobName).eq(JobInfo::getJobDescription, teamId).eq(JobInfo::getStatus, 1));
    }
}

package com.maersk.powerJob;

import com.alibaba.fastjson.JSON;
import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.maersk.domain.CarrierSearchMax;
import com.maersk.domain.CommandEntity2;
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
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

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

    public static boolean updateRedisBookJob(String jobName, String username,String password,String detailsId) {
        log.info("准备更新任务:{}的下单账号->{}", jobName, username);
        JobInfoServiceImpl jobInfoService = SpringContextUtil.getBean(JobInfoServiceImpl.class);
        JobInfo one = jobInfoService.getOne(Wrappers.<JobInfo>lambdaQuery().eq(JobInfo::getJobName, jobName).eq(JobInfo::getStatus, 1));
        if (one == null) {
            log.warn("任务不存在");
            return false;
        }
        PowerJobClient powerJobClient1 = powerJobClient;
        ResultDTO<JobInfoDTO> jobInfoDTOResultDTO = powerJobClient1.fetchJob(one.getId());
        JobInfoDTO data = jobInfoDTOResultDTO.getData();
        String jobParams = data.getJobParams();
        Map map = JSON.parseObject(jobParams, Map.class);
        String bookListStr = (String) map.get("bookList");
        List<CommandEntity2> commandEntity2s = JSON.parseArray(bookListStr, CommandEntity2.class);
        // 新的 account 和 password
        // 正则表达式模式
        Pattern accountPattern = Pattern.compile("--account\u003d\u0027(.*?)\u0027");
        Pattern passwordPattern = Pattern.compile("--password\u003d\u0027(.*?)\u0027");
        for (CommandEntity2 commandEntity2 : commandEntity2s) {
            if (commandEntity2.getDetailsId().equals(detailsId)){
                String command = commandEntity2.getCommand();
                // 替换 account
                java.util.regex.Matcher accountMatcher = accountPattern.matcher(command);
                if (accountMatcher.find()) {
                    command = command.replace(accountMatcher.group(1), username);
                    log.info("替换下单账号:{}->{}", accountMatcher.group(1), username);
                }

                // 替换 password
                Matcher passwordMatcher = passwordPattern.matcher(command);
                if (passwordMatcher.find()) {
                    command = command.replace(passwordMatcher.group(1), password);
                }
                commandEntity2.setCommand(command);
                break;
            }
        }
        map.put("bookList", JSON.toJSONString(commandEntity2s));
        String newMap = JSON.toJSONString(map);
        SaveJobInfoRequest request = new SaveJobInfoRequest();
        request.setJobName(jobName);
        request.setId(data.getId());
        request.setJobDescription(data.getJobDescription());
        request.setAppId(data.getAppId());
        request.setTimeExpressionType(TimeExpressionType.FIXED_RATE);  //固定延迟毫秒
        request.setConcurrency(data.getConcurrency());
        request.setJobParams(newMap);
        request.setTimeExpression(data.getTimeExpression());
        request.setProcessorInfo(data.getProcessorInfo());
        request.setProcessorType(ProcessorType.BUILT_IN);
        request.setTaskRetryNum(data.getTaskRetryNum());
        request.setInstanceTimeLimit(data.getInstanceTimeLimit());
        request.setInstanceRetryNum(data.getInstanceRetryNum());
        request.setMinCpuCores(data.getMinCpuCores());     //最小CPU限制
        request.setMinMemorySpace(data.getMinMemorySpace());  //最小内存限制
        request.setMinDiskSpace(data.getMinDiskSpace());    //最小磁盘限制
        request.setDesignatedWorkers(data.getDesignatedWorkers());
        request.setMaxWorkerCount(data.getMaxWorkerCount());
        request.setDispatchStrategy(DispatchStrategy.SPECIFY);
        request.setDesignatedWorkers(data.getDesignatedWorkers());
        request.setDispatchStrategyConfig(data.getDispatchStrategyConfig());
        request.setExecuteType(ExecuteType.STANDALONE);
        request.setEnable(true);
        boolean success = powerJobClient1.saveJob(request).isSuccess();
        if (success){
            log.info("更新任务:{}的下单账号->{}完毕", jobName, username);
        }
        return success;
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
     * @param retry       重试次数
     * @return boolean
     * @author 刘东钦
     * @create 2024/11/27,下午2:41
     **/
    public static boolean createJob(String jobName, String teamId, String params, Long appId, String frequency, String processInfo, Integer retry) {
        SaveJobInfoRequest request = new SaveJobInfoRequest();
        request.setJobName(jobName);
        request.setJobDescription(teamId);
        request.setJobParams(params);
        request.setAppId(appId);
        request.setConcurrency(80);
        request.setTimeExpressionType(TimeExpressionType.FIXED_RATE);  //固定延迟毫秒
        request.setTimeExpression(frequency);
        request.setProcessorInfo(processInfo);
        request.setProcessorType(ProcessorType.BUILT_IN);
        request.setInstanceRetryNum(0);
        request.setInstanceTimeLimit(0L);
        request.setTaskRetryNum(retry);
        request.setMinCpuCores(0);     //最小CPU限制
        request.setMinMemorySpace(0);  //最小内存限制
        request.setMinDiskSpace(0);    //最小磁盘限制
        request.setMaxWorkerCount(0);
        request.setDispatchStrategy(DispatchStrategy.SPECIFY);
        request.setExecuteType(ExecuteType.STANDALONE);
        request.setEnable(true);
        PowerJobClient powerJobClient1 = powerJobClient;
        ResultDTO<Long> longResultDTO = powerJobClient1.saveJob(request);
        log.info("创建任务被调用");
        return longResultDTO.isSuccess();
    }
    public static boolean createJobSpecify(String jobName, String teamId, String params, Long appId, String frequency, String processInfo, Integer retry) {
        SaveJobInfoRequest request = new SaveJobInfoRequest();
        request.setJobName(jobName);
        request.setJobDescription(teamId);
        request.setJobParams(params);
        request.setAppId(appId);
        request.setConcurrency(200);
        request.setTimeExpressionType(TimeExpressionType.FIXED_RATE);  //固定延迟毫秒
        request.setTimeExpression(frequency);
        request.setProcessorInfo(processInfo);
        request.setProcessorType(ProcessorType.BUILT_IN);
        request.setInstanceRetryNum(0);
        request.setInstanceTimeLimit(0L);
        request.setTaskRetryNum(retry);
        request.setMinCpuCores(0);     //最小CPU限制
        request.setMinMemorySpace(0);  //最小内存限制
        request.setMinDiskSpace(0);    //最小磁盘限制
        request.setMaxWorkerCount(0);
        request.setDispatchStrategy(DispatchStrategy.SPECIFY);
        request.setDesignatedWorkers("172.28.16.8:28889");
        request.setExecuteType(ExecuteType.STANDALONE);
        request.setEnable(true);
        PowerJobClient powerJobClient1 = powerJobClient;
        ResultDTO<Long> longResultDTO = powerJobClient1.saveJob(request);
        log.info("创建任务被调用");
        return longResultDTO.isSuccess();
    }
    public static boolean createJobSpecifyNew(String jobName, String teamId, String params, Long appId, String frequency, String processInfo, Integer retry) {
        SaveJobInfoRequest request = new SaveJobInfoRequest();
        request.setJobName(jobName);
        request.setJobDescription(teamId);
        request.setJobParams(params);
        request.setAppId(appId);
        request.setConcurrency(200);
        request.setTimeExpressionType(TimeExpressionType.FIXED_RATE);  //固定延迟毫秒
        request.setTimeExpression(frequency);
        request.setProcessorInfo(processInfo);
        request.setProcessorType(ProcessorType.BUILT_IN);
        request.setInstanceRetryNum(0);
        request.setInstanceTimeLimit(0L);
        request.setTaskRetryNum(retry);
        request.setMinCpuCores(0);     //最小CPU限制
        request.setMinMemorySpace(0);  //最小内存限制
        request.setMinDiskSpace(0);    //最小磁盘限制
        request.setMaxWorkerCount(0);
        request.setDispatchStrategy(DispatchStrategy.SPECIFY);
        request.setDesignatedWorkers("172.28.16.72:28889");
        request.setExecuteType(ExecuteType.STANDALONE);
        request.setEnable(true);
        PowerJobClient powerJobClient1 = powerJobClient;
        ResultDTO<Long> longResultDTO = powerJobClient1.saveJob(request);
        log.info("创建任务被调用");
        return longResultDTO.isSuccess();
    }
    /**
     * 创建coriId任务
     *
     * @param jobName
     * @param teamId
     * @param params
     * @param appId
     * @param processInfo
     * @param retry
     * @return boolean
     * @author 刘东钦
     * @create 2024/11/30,上午9:02
     **/
    public static boolean createCoriIdJob(String jobName, String teamId, String params, Long appId, String processInfo, Integer retry) {
        SaveJobInfoRequest request = new SaveJobInfoRequest();
        request.setJobName(jobName);
        request.setJobDescription(teamId);
        request.setJobParams(params);
        request.setAppId(appId);
        request.setConcurrency(50);
        request.setTimeExpressionType(TimeExpressionType.FIXED_RATE);  //固定延迟毫秒
        request.setTimeExpression("22000");
        request.setProcessorInfo(processInfo);
        request.setProcessorType(ProcessorType.BUILT_IN);
        request.setInstanceRetryNum(0);
        request.setInstanceTimeLimit(0L);
        request.setTaskRetryNum(retry);
        request.setMinCpuCores(0);     //最小CPU限制
        request.setMinMemorySpace(0);  //最小内存限制
        request.setMinDiskSpace(0);    //最小磁盘限制
        request.setMaxWorkerCount(0);
        request.setDispatchStrategy(DispatchStrategy.SPECIFY);
        request.setDesignatedWorkers("172.28.16.69:28889");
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
        }else{
            log.info("任务存在");
        }
        PowerJobClient powerJobClient1 = powerJobClient;
        ResultDTO<JobInfoDTO> jobInfoDTOResultDTO = powerJobClient1.fetchJob(one.getId());
        JobInfoDTO data = jobInfoDTOResultDTO.getData();
        data.setTimeExpression(frequency);
        SaveJobInfoRequest request = new SaveJobInfoRequest();
        request.setJobName(jobName);
        request.setId(one.getId());
        request.setJobDescription(data.getJobDescription());
        request.setJobParams(data.getJobParams());
        request.setAppId(appId);
        request.setTimeExpressionType(TimeExpressionType.FIXED_RATE);  //固定延迟毫秒
        request.setConcurrency(50);
        request.setTimeExpression(frequency);
        request.setProcessorInfo(data.getProcessorInfo());
        request.setProcessorType(ProcessorType.BUILT_IN);
        request.setTaskRetryNum(0);
        request.setInstanceTimeLimit(0L);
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
        return jobInfoService.getOne(Wrappers.<JobInfo>lambdaQuery().eq(JobInfo::getJobName, jobName).eq(JobInfo::getJobDescription, teamId));
    }

    private static SaveJobInfoRequest createBaseRequest(String jobName, String appId, String params, Long maxInstanceNum, String processorType, Integer executeType) {
        SaveJobInfoRequest request = new SaveJobInfoRequest();
        request.setId(null);
        request.setJobName(jobName);
        request.setAppId(Long.valueOf(appId));
        request.setJobDescription(String.format("任务：%s", jobName));
        request.setJobParams(params);
        request.setTimeExpressionType(TimeExpressionType.FIXED_RATE);
        request.setTimeExpression("5000");
        if (executeType == 0) {
            request.setExecuteType(ExecuteType.STANDALONE);
        } else if (executeType == 1) {
            request.setExecuteType(ExecuteType.BROADCAST);
        } else {
            request.setExecuteType(ExecuteType.MAP);
        }
        request.setProcessorType(ProcessorType.valueOf("EMBEDDED_JAVA"));
        request.setProcessorInfo(processorType);
        request.setConcurrency(5);
        request.setInstanceTimeLimit(30000L);
        request.setInstanceRetryNum(0);
        request.setTaskRetryNum(0);
        request.setMaxInstanceNum(maxInstanceNum.intValue());

        request.setEnable(true);
        request.setDispatchStrategy(DispatchStrategy.HEALTH_FIRST);
        request.setMaxWorkerCount(maxInstanceNum.intValue());

        try {
            java.lang.reflect.Method setEnableLogReportMethod = request.getClass().getMethod("setEnableLogReport", boolean.class);
            setEnableLogReportMethod.invoke(request, false);
        } catch (Exception e) {
            log.info("当前PowerJob版本不支持设置日志报告开关，忽略此设置");
        }

        return request;
    }


    public static boolean testC(String jobName, String teamId, String params, Long appId, String frequency, String processInfo, Integer retry) {
        SaveJobInfoRequest request = new SaveJobInfoRequest();
        request.setJobName(jobName);
        request.setJobDescription(teamId);
        request.setJobParams(params);
        request.setAppId(appId);
        request.setConcurrency(200);
        request.setTimeExpressionType(TimeExpressionType.FIXED_RATE);  //固定延迟毫秒
        request.setTimeExpression(frequency);
        request.setProcessorInfo(processInfo);
        request.setProcessorType(ProcessorType.BUILT_IN);
        request.setInstanceRetryNum(0);
        request.setInstanceTimeLimit(0L);
        request.setTaskRetryNum(retry);
        request.setMinCpuCores(0);     //最小CPU限制
        request.setMinMemorySpace(0);  //最小内存限制
        request.setMinDiskSpace(0);    //最小磁盘限制
        request.setMaxWorkerCount(0);
        request.setDispatchStrategy(DispatchStrategy.SPECIFY);
        request.setDesignatedWorkers("172.28.16.51:28888");
        request.setExecuteType(ExecuteType.STANDALONE);
        request.setEnable(true);
        PowerJobClient powerJobClient1 = powerJobClient;
        ResultDTO<Long> longResultDTO = powerJobClient1.saveJob(request);
        log.info("创建任务被调用");
        return longResultDTO.isSuccess();
    }
}

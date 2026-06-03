package com.maersk.powerJob;

import com.alibaba.fastjson.JSON;
import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.maersk.domain.LoginMSG;
import com.maersk.domain.MaerskBookAccounts2;
import com.maersk.domain.MaerskBookIpPool2;
import com.maersk.service.impl.MaerskBookAccounts2ServiceImpl;
import com.maersk.service.impl.MaerskBookIpPool2ServiceImpl;
import lombok.extern.slf4j.Slf4j;
import org.quartz.JobDataMap;
import org.quartz.JobDetail;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Component;
import tech.powerjob.worker.core.processor.ProcessResult;
import tech.powerjob.worker.core.processor.TaskContext;
import tech.powerjob.worker.core.processor.sdk.BasicProcessor;
import tech.powerjob.worker.log.OmsLogger;

import java.io.IOException;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

@Slf4j
@Component
public class BookLoginProcessor implements BasicProcessor {
    @Autowired
    private MaerskBookAccounts2ServiceImpl maerskBookAccounts2Service;
    @Autowired
    @Qualifier("redisTemplate2")
    private RedisTemplate<Object, Object> redisTemplate2;
    @Autowired
    private MaerskBookIpPool2ServiceImpl maerskBookIpPool2Service;
    private static final String LOGIN_KEEP_KEY_PREFIX = "LoginKeep:";
    private static final String LOGIN_FLAG_KEY_PREFIX = "LoginFlag:";


    private int currentIpIndex = 0;
    @Override
    public ProcessResult process(TaskContext context) throws Exception {
        CompletableFuture.runAsync(() -> {
            // 异步任务处理逻辑
            OmsLogger omsLogger = context.getOmsLogger();
            // 获取任务参数
            String jobParams = context.getJobParams();
            Map jobDataMap = JSON.parseObject(jobParams, Map.class);
            String basicCommand = (String) jobDataMap.get("basicCommand");
            Integer teamId = (Integer) jobDataMap.get("teamId");
            List<MaerskBookIpPool2> ipPool = maerskBookIpPool2Service.list();
            List<MaerskBookAccounts2> maerskBookAccounts2List = maerskBookAccounts2Service.list(Wrappers.<MaerskBookAccounts2>lambdaQuery().eq(MaerskBookAccounts2::getTeamId, teamId));
            for (MaerskBookAccounts2 maerskBookAccount : maerskBookAccounts2List) {
                try {
                    handleAccount(maerskBookAccount, basicCommand, ipPool);
                } catch (IOException | InterruptedException e) {
                    throw new RuntimeException(e);
                }
            }
        });
        return new ProcessResult(true, "下单账号登录执行完毕...");
    }

    private void handleAccount(MaerskBookAccounts2 maerskBookAccounts2, String basicCommand, List<MaerskBookIpPool2> ipPool) throws IOException, InterruptedException {
        String insideIp = ipPool.get(currentIpIndex).getInsideIp();
        currentIpIndex = (currentIpIndex + 1) % ipPool.size();
        String username = maerskBookAccounts2.getUsername();
        Long expire = redisTemplate2.getExpire(LOGIN_KEEP_KEY_PREFIX + username);
        if (expire!=null&&expire>5000){
            return;
        }
        maerskBookAccounts2.setStatus(false);
        maerskBookAccounts2.setUpdateTime(LocalDateTime.now());
        maerskBookAccounts2Service.updateById(maerskBookAccounts2);
        String password = maerskBookAccounts2.getPassword();
        Integer id = Math.toIntExact(maerskBookAccounts2.getId());
        LoginMSG loginMSG = new LoginMSG(id,username,password,basicCommand.replace("{username}", username).replace("{password}", password).replace("{id}", id.toString()));
        redisTemplate2.convertAndSend(insideIp, loginMSG);
        try {
            TimeUnit.MILLISECONDS.sleep(500);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            e.printStackTrace();
        }
        log.info("{}:发送下单登录账号登录请求->{}",username,insideIp);
    }
}

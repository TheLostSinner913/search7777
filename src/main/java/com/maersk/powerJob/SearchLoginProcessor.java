package com.maersk.powerJob;

import com.alibaba.fastjson.JSON;
import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.maersk.domain.LoginMSG;
import com.maersk.domain.MaerskBookIpPool2;
import com.maersk.domain.MaerskSearchAccounts2;
import com.maersk.service.impl.MaerskBookIpPool2ServiceImpl;
import com.maersk.service.impl.MaerskSearchAccounts2ServiceImpl;
import lombok.extern.slf4j.Slf4j;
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
public class SearchLoginProcessor implements BasicProcessor {
    @Autowired
    private MaerskSearchAccounts2ServiceImpl maerskSearchAccounts2Service;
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
            List<MaerskSearchAccounts2> maerskSearchAccounts2List = maerskSearchAccounts2Service.list(Wrappers.<MaerskSearchAccounts2>lambdaQuery().eq(MaerskSearchAccounts2::getTeamId, teamId));
            for (MaerskSearchAccounts2 maerskSearchAccount :maerskSearchAccounts2List ) {
                try {
                    handleAccount(maerskSearchAccount, basicCommand,ipPool,omsLogger);
                } catch (IOException e) {
                    throw new RuntimeException(e);
                } catch (InterruptedException e) {
                    throw new RuntimeException(e);
                }
            }
        });

        return new ProcessResult(true, "查询账号登录执行完毕...");
    }

    private void handleAccount(MaerskSearchAccounts2 maerskSearchAccounts2, String basicCommand, List<MaerskBookIpPool2> ipPool, OmsLogger omsLogger) throws IOException, InterruptedException {
        String insideIp = ipPool.get(currentIpIndex).getInsideIp();
        currentIpIndex = (currentIpIndex + 1) % ipPool.size();
        String username = maerskSearchAccounts2.getUsername();
        Long expire = redisTemplate2.getExpire(LOGIN_KEEP_KEY_PREFIX + username);
        if (expire!=null&&expire>5000){
            return;
        }
        maerskSearchAccounts2.setStatus(false);
        maerskSearchAccounts2.setUpdateTime(LocalDateTime.now());
        maerskSearchAccounts2Service.updateById(maerskSearchAccounts2);

        String password = maerskSearchAccounts2.getPassword();
        Integer id = Math.toIntExact(maerskSearchAccounts2.getId());
        LoginMSG loginMSG = new LoginMSG(id,username,password,basicCommand.replace("{username}", username).replace("{password}", password).replace("{id}", id.toString()));
        redisTemplate2.convertAndSend(insideIp, loginMSG);
        try {
            TimeUnit.MILLISECONDS.sleep(500);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            e.printStackTrace();
        }
        omsLogger.info("{}:发送查询登录账号登录请求->{}",username,insideIp);
    }
}

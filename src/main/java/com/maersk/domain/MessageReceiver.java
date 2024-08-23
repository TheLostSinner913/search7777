package com.maersk.domain;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.TypeReference;
import com.maersk.service.IVesselMaerskPodParamService;
import com.maersk.service.IVesselMaerskPolParamService;
import com.maersk.service.IVesselPodParamService;
import com.maersk.service.IVesselPolParamService;
import com.maersk.service.impl.*;
import lombok.extern.slf4j.Slf4j;
import org.quartz.JobDataMap;
import org.quartz.Scheduler;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.mail.MailProperties;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.mail.javamail.JavaMailSender;
import org.springframework.mail.javamail.MimeMessageHelper;
import org.springframework.stereotype.Component;
import org.thymeleaf.TemplateEngine;
import org.thymeleaf.context.Context;

import javax.mail.MessagingException;
import javax.mail.internet.MimeMessage;
import java.io.IOException;

import java.util.Map;

@Component
@Slf4j
public class MessageReceiver {
    @Autowired
    private Scheduler scheduler;
    @Autowired
    private IVesselPolParamService vesselPolParamService;
    @Autowired
    private IVesselPodParamService vesselPodParamService;
    @Autowired
    private IVesselMaerskPolParamService vesselMaerskPolParamService;
    @Autowired
    private IVesselMaerskPodParamService vesselMaerskPodParamService;
    @Autowired
    private MaerskUserOrdersServiceImpl maerskUserOrdersService;
    @Autowired
    private RabbitTemplate rabbitTemplate;
    @Autowired
    private MaerskOrderDetailsServiceImpl maerskOrderDetailsService;
    @Autowired
    private MaerskUserAccountsServiceImpl maerskUserAccountsService;
    @Autowired
    private MaerskMonitorAccountsServiceImpl maerskMonitorAccountsService;
    @Autowired
    @Qualifier("redisTemplate1")
    private RedisTemplate<Object, Object> redisTemplate1;
    @Autowired
    @Qualifier("redisTemplate2")
    private RedisTemplate<Object, Object> redisTemplate2;
    @Autowired
    private MaerskCrawlerResultServiceImpl maerskCrawlerResultService;
    @Autowired
    private MaerskMonitorJsonServiceImpl maerskMonitorJsonService;
    @Autowired
    private JavaMailSender mailSender;
    @Autowired
    private MailProperties mailProperties;
    @Autowired
    private TemplateEngine templateEngine;

    private String[] mailList = {"samsara9132@126.com", "kang.an@spotallkinds.com", "1124561971@qq.com","arthurwu@ksdscm.com","510581450@qq.com","op1@ksdscm.com","op2@ksdscm.com","op3@ksdscm.com","op4@ksdscm.com","cs1@ksdscm.com","cs2@ksdscm.com","op001@ksdscm.com"};

    public void receiveMessage(String message) {
        Map<String, Object> map = JSON.parseObject(message, new TypeReference<Map<String, Object>>(){});
        JobDataMap jobDataMap = new JobDataMap(map);
        /*try {
            jobDataMap = JSON.parseObject(message, JobDataMap.class);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }*/
        String command = jobDataMap.getString("newCommand");
        long id = System.currentTimeMillis();
        log.info("当前执行的任务为：{}", command);
        //本机执行脚本
        try {
            ProcessBuilder builder = new ProcessBuilder("bash", "-c", command);
            builder.redirectErrorStream(true); // 合并标准输出和错误输出
            Process process = builder.start();
            // 等待命令执行完成
            int exitCode = process.waitFor();
            if (exitCode == 0) {
                log.info("命令执行成功！");
            } else {
                log.warn("命令执行出错，退出代码：" + exitCode);
            }
        } catch (IOException e) {
            e.printStackTrace();
        } catch (InterruptedException e) {
            e.printStackTrace();
        }
        //doMonitorListener(jobDataMap,redisTemplate2);
    }

    private void sendEmail(String[] to, String subject, String vesselName, String etd, String status1, String status2) throws MessagingException {
        MimeMessage message = mailSender.createMimeMessage();
        // 使用true表示需要创建一个multipart message
        MimeMessageHelper helper = new MimeMessageHelper(message, true);
        helper.setFrom(mailProperties.getUsername());
        helper.setTo(to);
        helper.setSubject(subject);
        // 使用Thymeleaf渲染邮件内容
        Context context = new Context();
        context.setVariable("vesselAndVoyage", vesselName);
        context.setVariable("departureDate", etd);
        context.setVariable("status1", status1);
        context.setVariable("status2", status2);
        String htmlContent = templateEngine.process("emailTemplate", context);
        helper.setText(htmlContent, true); // 第二个参数表示html格式
        mailSender.send(message);
        log.info("邮件发送完毕");
    }
}

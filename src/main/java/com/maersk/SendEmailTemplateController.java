package com.maersk;

import com.maersk.domain.BookDoneEmailEntity;
import com.maersk.domain.EmailConfig;
import com.maersk.domain.ShippingPriceMaintenanceRobot;
import com.maersk.service.impl.ShippingPriceMaintenanceRobotServiceImpl;
import com.sun.mail.imap.IMAPMessage;
import lombok.extern.slf4j.Slf4j;
import org.jsoup.Jsoup;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.mail.MailProperties;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.mail.javamail.JavaMailSender;
import org.springframework.mail.javamail.JavaMailSenderImpl;
import org.springframework.mail.javamail.MimeMessageHelper;
import org.springframework.scheduling.annotation.Async;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.client.RestTemplate;
import org.thymeleaf.TemplateEngine;
import org.thymeleaf.context.Context;

import javax.annotation.PostConstruct;
import javax.mail.*;
import javax.mail.internet.InternetAddress;
import javax.mail.internet.MimeMessage;
import javax.mail.internet.MimeMultipart;
import javax.mail.search.FlagTerm;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;

import java.util.regex.Matcher;
import java.util.regex.Pattern;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.util.StringUtils;

@RestController
@RequestMapping("email")
@Slf4j
public class SendEmailTemplateController {
    @Autowired
    private JavaMailSender mailSender;
    @Autowired
    private MailProperties mailProperties;
    @Autowired
    private TemplateEngine templateEngine;

    @Autowired
    private ShippingPriceMaintenanceRobotServiceImpl shippingPriceMaintenanceRobotService;

    // 移除线程池字段，改用Spring的@Async注解

    @PostConstruct
    public void init() {
        log.info("开始初始化SendEmailTemplateController");

        try {
            // 初始化要监控的邮箱列表，可以从配置文件或数据库读取
            monitoredEmails.add(new EmailConfig("测试", "imap.feishu.cn", "monitor@spotallkinds.com", "I4HeX55UhdyAKroh",
                    "samsara913@126.com"));

            log.info("SendEmailTemplateController初始化完成");
        } catch (Exception e) {
            log.error("SendEmailTemplateController初始化失败: {}", e.getMessage(), e);
            throw e;
        }
    }

    // 配置多个子邮箱账户
    private List<EmailConfig> monitoredEmails = new ArrayList<>();

    // 在构造方法或@PostConstruct中初始化监控邮箱列表
    public SendEmailTemplateController() {
        // 已移至init方法中初始化
    }

    @PostMapping("/BookDone")
    public ResponseEntity<?> sendBookDoneTest(@RequestBody BookDoneEmailEntity bookDoneEmailEntity) {
        log.info("=== 收到BookDone请求 === 邮箱: {}, 订单号: {}", bookDoneEmailEntity.getEmail(), bookDoneEmailEntity.getBn());

        // 参数验证
        if (bookDoneEmailEntity.getEmail() == null || bookDoneEmailEntity.getEmail().trim().isEmpty()) {
            log.error("邮箱地址不能为空");
            return ResponseEntity.badRequest().body("邮箱地址不能为空");
        }

        // 使用Spring的@Async注解进行异步处理
        try {
            processEmailAsync(bookDoneEmailEntity);
            log.info("=== 邮件发送任务已提交 === 邮箱: {}", bookDoneEmailEntity.getEmail());
            return ResponseEntity.status(HttpStatus.ACCEPTED).body("邮件发送请求已接受");
        } catch (Exception e) {
            log.error("=== 提交邮件发送任务失败 === 错误: {}", e.getMessage(), e);
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body("提交邮件发送任务失败: " + e.getMessage());
        }
    }

    @Async("emailExecutor")
    public void processEmailAsync(BookDoneEmailEntity bookDoneEmailEntity) {
        String threadName = Thread.currentThread().getName();
        log.info("=== 异步邮件发送任务开始 === 线程: {}, 邮箱: {}", threadName, bookDoneEmailEntity.getEmail());

        try {
            // 发送邮件
            sendBookDoneEmail(bookDoneEmailEntity);
            log.info("=== 异步邮件发送任务完成 === 线程: {}, 邮箱: {}", threadName, bookDoneEmailEntity.getEmail());
        } catch (Exception e) {
            log.error("=== 异步邮件发送任务失败 === 线程: {}, 邮箱: {}, 错误: {}",
                    threadName, bookDoneEmailEntity.getEmail(), e.getMessage(), e);
        }
    }

    // 添加同步测试接口用于调试
    @PostMapping("/BookDone/sync")
    public ResponseEntity<?> sendBookDoneSync(@RequestBody BookDoneEmailEntity bookDoneEmailEntity) {
        log.info("=== 收到BookDone同步请求 === 邮箱: {}, 订单号: {}", bookDoneEmailEntity.getEmail(), bookDoneEmailEntity.getBn());

        try {
            sendBookDoneEmail(bookDoneEmailEntity);
            log.info("=== 同步邮件发送成功 === 邮箱: {}", bookDoneEmailEntity.getEmail());
            return ResponseEntity.ok("邮件发送成功");
        } catch (Exception e) {
            log.error("=== 同步发送邮件失败 === 邮箱: {}, 错误: {}", bookDoneEmailEntity.getEmail(), e.getMessage(), e);
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body("邮件发送失败: " + e.getMessage());
        }
    }

    // 健康检查接口
    @GetMapping("/health")
    public ResponseEntity<?> healthCheck() {
        log.info("=== 邮件服务健康检查 ===");

        Map<String, Object> health = new HashMap<>();
        health.put("status", "UP");
        health.put("timestamp", LocalDateTime.now().format(DateTimeFormatter.ISO_LOCAL_DATE_TIME));
        health.put("service", "EmailService");
        health.put("version", "2.0");

        // 检查邮件配置
        try {
            health.put("mailSender", mailSender != null ? "OK" : "NULL");
            health.put("templateEngine", templateEngine != null ? "OK" : "NULL");
            health.put("mailProperties", mailProperties != null ? "OK" : "NULL");
        } catch (Exception e) {
            health.put("error", e.getMessage());
            health.put("status", "DOWN");
        }

        return ResponseEntity.ok(health);
    }

    // 异步测试接口
    @PostMapping("/test/async")
    public ResponseEntity<?> testAsync() {
        log.info("=== 开始异步测试 ===");

        try {
            testAsyncMethod();
            return ResponseEntity.ok("异步测试已启动，请查看日志");
        } catch (Exception e) {
            log.error("=== 异步测试失败 ===", e);
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body("异步测试失败: " + e.getMessage());
        }
    }

    @Async("emailExecutor")
    public void testAsyncMethod() {
        String threadName = Thread.currentThread().getName();
        log.info("=== 异步测试方法开始 === 线程: {}", threadName);

        try {
            // 模拟一些工作
            Thread.sleep(2000);
            log.info("=== 异步测试方法完成 === 线程: {}", threadName);
        } catch (InterruptedException e) {
            log.error("=== 异步测试方法被中断 === 线程: {}", threadName, e);
            Thread.currentThread().interrupt();
        }
    }

    // 邮件发送的核心方法
    private void sendBookDoneEmail(BookDoneEmailEntity bookDoneEmailEntity) throws MessagingException {
        log.info("进入sendBookDoneEmailAsync方法，开始处理邮件发送");

        String title = "下单成功!";
        log.info("创建邮件消息，标题: {}", title);

        MimeMessage message = mailSender.createMimeMessage();
        MimeMessageHelper helper = new MimeMessageHelper(message, true);
        helper.setFrom(mailProperties.getUsername());
        helper.setTo(bookDoneEmailEntity.getEmail());
        helper.setSubject(title);

        log.info("设置邮件基本信息完成，收件人: {}", bookDoneEmailEntity.getEmail());

        // 使用Thymeleaf渲染邮件内容
        Context context = new Context();
        Map<String, Object> variables = new HashMap<>();
        variables.put("POL", bookDoneEmailEntity.getPol());
        variables.put("POD", bookDoneEmailEntity.getPod());
        variables.put("ETD", bookDoneEmailEntity.getEtd());
        variables.put("SHIP_NAME", bookDoneEmailEntity.getShipName());
        variables.put("PRICE", "$" + bookDoneEmailEntity.getPrice());
        variables.put("BOX_COUNT", bookDoneEmailEntity.getBoxCount());
        variables.put("CONTAINER_TYPE", bookDoneEmailEntity.getCntrType());
        variables.put("DET", bookDoneEmailEntity.getDet() != null ? "大于等于" + bookDoneEmailEntity.getDet() : "无");
        variables.put("BN", bookDoneEmailEntity.getBn());
        variables.put("ACCOUNT", bookDoneEmailEntity.getAccount());
        variables.put("COSTUMER_NUMBER",
                bookDoneEmailEntity.getCostumerNumber() != null ? bookDoneEmailEntity.getCostumerNumber() : "无");
        context.setVariables(variables);

        log.info("准备渲染Thymeleaf模板，模板名: BookDone");
        String htmlContent = templateEngine.process("BookDone", context);
        log.info("Thymeleaf模板渲染完成，内容长度: {}", htmlContent.length());

        helper.setText(htmlContent, true); // 第二个参数表示html格式

        log.info("开始发送邮件...");
        mailSender.send(message);
        log.info("成功发送邮件到: {}, 订单号: {}", bookDoneEmailEntity.getEmail(), bookDoneEmailEntity.getBn());
    }

    // @Scheduled(fixedRate = 60000)
    public void monitorInbox() {
        log.info("开始检索询价邮件...");

        // 遍历所有配置的邮箱进行监控
        for (EmailConfig emailConfig : monitoredEmails) {
            monitorSingleInbox(emailConfig);
        }
    }

    private void monitorSingleInbox(EmailConfig emailConfig) {
        Store store = null;
        Folder inbox = null;
        try {
            log.info("开始检索邮箱: {}", emailConfig.getUsername());

            // 配置邮箱会话
            Properties props = new Properties();
            props.put("mail.store.protocol", "imaps");
            props.put("mail.imaps.host", emailConfig.getImapHost());
            props.put("mail.imaps.port", "993");
            props.put("mail.imaps.ssl.enable", "true");

            Session session = Session.getInstance(props);
            store = session.getStore("imaps");
            store.connect(emailConfig.getImapHost(), emailConfig.getUsername(), emailConfig.getPassword());

            inbox = store.getFolder("INBOX");
            inbox.open(Folder.READ_WRITE);

            // 获取未读邮件
            Message[] messages = inbox.search(new FlagTerm(new Flags(Flags.Flag.SEEN), false));
            log.info("发现 {} 封未读邮件", messages.length);

            for (Message message : messages) {
                try {
                    // 检查是否有抄送给此监控邮箱的情况
                    if (isCopiedToMonitoredEmail(message, emailConfig)) {
                        log.info("发现抄送给监控邮箱的邮件，准备解析...");
                        processInquiryEmail(message, emailConfig);
                    }
                } catch (Exception e) {
                    log.error("处理邮件失败: {}", e.getMessage(), e);
                }
            }

            inbox.close(false);
            store.close();
        } catch (Exception e) {
            log.error("邮箱 {} 监控异常: {}", emailConfig.getUsername(), e.getMessage(), e);
            if (inbox != null && inbox.isOpen())
                try {
                    inbox.close(false);
                } catch (Exception ex) {
                }
            if (store != null && store.isConnected())
                try {
                    store.close();
                } catch (Exception ex) {
                }
        }
    }

    // 判断邮件是否抄送给监控的邮箱
    private boolean isCopiedToMonitoredEmail(Message message, EmailConfig emailConfig) throws MessagingException {
        // 检查主收件人列表
        Address[] toAddresses = message.getRecipients(Message.RecipientType.TO);
        boolean isSentToMainEmail = false;
        if (toAddresses != null) {
            for (Address address : toAddresses) {
                if (address instanceof InternetAddress) {
                    String email = ((InternetAddress) address).getAddress();
                    if (email.equalsIgnoreCase(emailConfig.getMainEmail())) {
                        isSentToMainEmail = true;
                        break;
                    }
                }
            }
        }

        // 如果邮件不是发送给主邮箱的，直接返回false
        if (!isSentToMainEmail) {
            return false;
        }

        // 检查抄送列表
        Address[] ccAddresses = message.getRecipients(Message.RecipientType.CC);
        if (ccAddresses != null) {
            for (Address address : ccAddresses) {
                if (address instanceof InternetAddress) {
                    String email = ((InternetAddress) address).getAddress();
                    if (email.equalsIgnoreCase(emailConfig.getUsername())) {
                        return true;
                    }
                }
            }
        }

        // 检查密送列表
        Address[] bccAddresses = message.getRecipients(Message.RecipientType.BCC);
        if (bccAddresses != null) {
            for (Address address : bccAddresses) {
                if (address instanceof InternetAddress) {
                    String email = ((InternetAddress) address).getAddress();
                    if (email.equalsIgnoreCase(emailConfig.getUsername())) {
                        return true;
                    }
                }
            }
        }

        return false;
    }

    // 处理询价邮件
    private void processInquiryEmail(Message message, EmailConfig emailConfig) throws Exception {
        String senderEmail = null;
        String content = null;

        // 提取发件人
        if (message instanceof IMAPMessage) {
            ((IMAPMessage) message).setPeek(true); // 避免标记为已读
            String[] froms = ((IMAPMessage) message).getHeader("From");
            for (String from : froms) {
                senderEmail = extractSender(from);
            }
            ((IMAPMessage) message).getInputStream();
        }

        // 提取内容
        content = extractTextFromMessage(message);
        log.info("解析完毕内容:{}, 发件人:{}", content, senderEmail);

        // 发送HTTP请求到Python项目
        RestTemplate restTemplate = new RestTemplate();
        String url = "http://101.34.253.208:5000/api/openai";
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        Map<String, String> requestBody = new HashMap<>();
        requestBody.put("content", content);
        HttpEntity<Map<String, String>> request = new HttpEntity<>(requestBody, headers);
        ResponseEntity<String> response = restTemplate.postForEntity(url, request, String.class);

        // 处理响应数据，生成HTML表格
        String htmlResponse = generateShippingRateTableHtml(response.getBody());

        // 使用子邮箱回复邮件给原发件人和主邮箱
        sendResponseEmail(senderEmail, emailConfig.getMainEmail(), htmlResponse, emailConfig);

        // 标记邮件为已读
        message.setFlag(Flags.Flag.SEEN, true);
    }

    /**
     * 从响应数据中解析出询价信息并查询运费，生成HTML表格
     */
    private String generateShippingRateTableHtml(String responseJson) {
        try {
            // 使用Jackson解析JSON
            ObjectMapper objectMapper = new ObjectMapper();
            JsonNode rootNode = objectMapper.readTree(responseJson);
            JsonNode shipmentsNode = rootNode.path("shipments");

            if (shipmentsNode.isArray() && shipmentsNode.size() > 0) {
                StringBuilder htmlBuilder = new StringBuilder();
                htmlBuilder.append("<div style='font-family: Arial, sans-serif;'>");
                htmlBuilder.append(
                        "<p>Thank you for your inquiry. Here are the shipping rates based on your request:</p>");

                // 创建表格头部
                htmlBuilder.append(
                        "<table border='1' cellpadding='5' cellspacing='0' style='border-collapse: collapse; width: 100%;'>");
                htmlBuilder.append("<tr style='background-color: #f2f2f2;'>");
                htmlBuilder.append("<th>Origin Port</th>");
                htmlBuilder.append("<th>Destination Port</th>");
                htmlBuilder.append("<th>Carrier</th>");
                htmlBuilder.append("<th>Container Type</th>");
                htmlBuilder.append("<th>ETD</th>");
                htmlBuilder.append("<th>ETA</th>");
                htmlBuilder.append("<th>Free Container Time</th>");
                htmlBuilder.append("<th>Price (USD)</th>");
                htmlBuilder.append("</tr>");

                // 遍历shipments数组，查询每个shipment的价格
                for (JsonNode shipment : shipmentsNode) {
                    String pol = shipment.path("pol").asText("");
                    String pod = shipment.path("pod").asText("");
                    String cntrType = shipment.path("cntrType").asText("");
                    int quantity = shipment.path("quantity").asInt(1);
                    String etdString = shipment.path("etd").asText("");

                    // 处理etd范围，如果是范围，取第一个日期
                    if (etdString.contains("_")) {
                        etdString = etdString.split("_")[0];
                    }

                    // 将日期字符串转换为LocalDateTime
                    LocalDateTime etd = null;
                    try {
                        if (!StringUtils.isEmpty(etdString)) {
                            LocalDate date = LocalDate.parse(etdString, DateTimeFormatter.ISO_DATE);
                            etd = date.atStartOfDay();
                        }
                    } catch (Exception e) {
                        log.error("日期解析错误: {}", etdString, e);
                    }

                    // 查询运价信息
                    List<ShippingPriceMaintenanceRobot> priceList = queryShippingPrices(pol, pod, cntrType, etd);

                    // 如果没有查到价格，添加一行"无可用价格"
                    if (priceList.isEmpty()) {
                        htmlBuilder.append("<tr>");
                        htmlBuilder.append("<td>").append(pol).append("</td>");
                        htmlBuilder.append("<td>").append(pod).append("</td>");
                        htmlBuilder.append(
                                "<td colspan='6' style='text-align: center;'>No available rates for this route</td>");
                        htmlBuilder.append("</tr>");
                    } else {
                        // 添加查询到的每个价格
                        for (ShippingPriceMaintenanceRobot price : priceList) {
                            htmlBuilder.append("<tr>");
                            htmlBuilder.append("<td>").append(price.getPol()).append("</td>");
                            htmlBuilder.append("<td>").append(price.getPod()).append("</td>");
                            htmlBuilder.append("<td>").append(price.getCarrier()).append("</td>");
                            htmlBuilder.append("<td>").append(price.getContainerType()).append("</td>");

                            // 格式化日期
                            String etdFormatted = price.getEtd() != null
                                    ? price.getEtd().format(DateTimeFormatter.ISO_DATE)
                                    : "";
                            String etaFormatted = price.getEta() != null
                                    ? price.getEta().format(DateTimeFormatter.ISO_DATE)
                                    : "";

                            htmlBuilder.append("<td>").append(etdFormatted).append("</td>");
                            htmlBuilder.append("<td>").append(etaFormatted).append("</td>");

                            // 构建免箱时间显示
                            String freeTime = "";
                            if (price.getDet() != null) {
                                freeTime += price.getDet() + "Det";
                            }
                            if (price.getDem() != null) {
                                if (!freeTime.isEmpty())
                                    freeTime += "+";
                                freeTime += price.getDem() + "Dem";
                            }
                            if (price.getDnd() != null) {
                                if (!freeTime.isEmpty())
                                    freeTime += "+";
                                freeTime += price.getDnd() + "Dnd";
                            }
                            if (freeTime.isEmpty())
                                freeTime = "N/A";

                            htmlBuilder.append("<td>").append(freeTime).append("</td>");
                            htmlBuilder.append("<td>USD").append(price.getBasicSeaFreightAndSurcharges())
                                    .append("</td>");
                            htmlBuilder.append("</tr>");
                        }
                    }
                }

                htmlBuilder.append("</table>");
                htmlBuilder.append(
                        "<p>Please note that these rates are subject to availability and may change without notice.</p>");
                htmlBuilder.append("<p>For further assistance, please do not hesitate to contact us.</p>");
                htmlBuilder.append("</div>");

                return htmlBuilder.toString();
            }
        } catch (Exception e) {
            log.error("生成运价表格失败: {}", e.getMessage(), e);
        }

        // 如果解析失败，返回原始响应数据
        return responseJson;
    }

    /**
     * 查询符合条件的运价信息
     */
    private List<ShippingPriceMaintenanceRobot> queryShippingPrices(String pol, String pod, String cntrType,
            LocalDateTime etd) {
        try {
            // 根据条件构建查询
            return shippingPriceMaintenanceRobotService.lambdaQuery()
                    .like(!StringUtils.isEmpty(pol), ShippingPriceMaintenanceRobot::getPol, pol)
                    .like(!StringUtils.isEmpty(pod), ShippingPriceMaintenanceRobot::getPod, pod)
                    .eq(!StringUtils.isEmpty(cntrType), ShippingPriceMaintenanceRobot::getContainerType, cntrType)
                    .ge(etd != null, ShippingPriceMaintenanceRobot::getEtd, etd)
                    .eq(ShippingPriceMaintenanceRobot::getEnable, true) // 只查询启用的价格
                    .eq(ShippingPriceMaintenanceRobot::getDeleted, false) // 未删除的
                    .orderByAsc(ShippingPriceMaintenanceRobot::getEtd)
                    .list();
        } catch (Exception e) {
            log.error("查询运价信息失败: {}", e.getMessage(), e);
            return new ArrayList<>();
        }
    }

    // 发送回复邮件给发件人和主邮箱
    private void sendResponseEmail(String senderEmail, String mainEmail, String responseContent,
            EmailConfig emailConfig) throws MessagingException {
        // 创建特定的JavaMailSender用于子邮箱
        JavaMailSenderImpl customMailSender = new JavaMailSenderImpl();
        customMailSender.setHost(emailConfig.getImapHost().replace("imap", "smtp")); // 将imap替换为smtp
        customMailSender.setPort(587); // 常用SMTP端口
        customMailSender.setUsername(emailConfig.getUsername());
        customMailSender.setPassword(emailConfig.getPassword());

        Properties props = customMailSender.getJavaMailProperties();
        props.put("mail.transport.protocol", "smtp");
        props.put("mail.smtp.auth", "true");
        props.put("mail.smtp.starttls.enable", "true");

        MimeMessage messageMail = customMailSender.createMimeMessage();
        MimeMessageHelper helper = new MimeMessageHelper(messageMail, true);
        helper.setFrom(emailConfig.getUsername());

        // 设置收件人(发件人)和抄送(主邮箱)
        helper.setTo(senderEmail);
        helper.setCc(mainEmail);

        helper.setSubject("询价回复");
        helper.setText(Objects.requireNonNull(responseContent), true); // 支持HTML格式

        customMailSender.send(messageMail);
        log.info("已使用子邮箱 {} 回复邮件给 {} 和 {}", emailConfig.getUsername(), senderEmail, mainEmail);
    }

    private String extractTextFromMessage(Part part) throws Exception {
        Object content = part.getContent();

        if (part.isMimeType("text/plain")) {
            return content.toString();
        } else if (part.isMimeType("text/html")) {
            return Jsoup.parse(content.toString()).text();
        } else if (content instanceof MimeMultipart) {
            MimeMultipart multipart = (MimeMultipart) content;
            StringBuilder textContent = new StringBuilder();
            for (int i = 0; i < multipart.getCount(); i++) {
                BodyPart bodyPart = multipart.getBodyPart(i);
                textContent.append(extractTextFromMessage(bodyPart));
            }
            return textContent.toString();
        }
        return "";
    }

    private String extractSender(String from) throws MessagingException {
        Pattern pattern = Pattern.compile("<([^>]+)>|([^\\s]+@[^\\s]+)");
        Matcher matcher = pattern.matcher(from);
        if (matcher.find()) {
            return matcher.group(1) != null ? matcher.group(1) : matcher.group(2);
        }
        return "未知发件人";
    }
}

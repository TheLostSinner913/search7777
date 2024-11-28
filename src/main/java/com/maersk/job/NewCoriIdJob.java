package com.maersk.job;

import com.baomidou.mybatisplus.core.toolkit.Wrappers;

import com.maersk.domain.MaerskOrderDetails2;
import com.maersk.service.impl.MaerskOrderDetails2ServiceImpl;
import lombok.extern.slf4j.Slf4j;
import org.quartz.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

@Slf4j
@Component
public class NewCoriIdJob implements Job {
    @Autowired
    private MaerskOrderDetails2ServiceImpl maerskOrderDetails2Service;
    @Autowired
    @Qualifier("redisTemplate2")
    private RedisTemplate<Object, Object> redisTemplate2;
    @Override
    public void execute(JobExecutionContext jobExecutionContext) throws JobExecutionException {
        JobDetail jobDetail = jobExecutionContext.getJobDetail();
        JobDataMap jobDataMap = jobDetail.getJobDataMap();
        String orderId = (String) jobDataMap.get("orderId");
        List<MaerskOrderDetails2> maerskOrderDetails = maerskOrderDetails2Service.list(Wrappers.<MaerskOrderDetails2>lambdaQuery().eq(MaerskOrderDetails2::getOrderId, orderId));
        // 创建一个任务数量大小的的线程池
        ExecutorService executorService = Executors.newFixedThreadPool(maerskOrderDetails.size());
        for (MaerskOrderDetails2 maerskOrderDetail : maerskOrderDetails) {
            executorService.submit(() -> {
                String redisKey="corid_{account}_{id}";
                redisKey=redisKey.replace("{account}",maerskOrderDetail.getAccount());
                Long expire = redisTemplate2.getExpire(redisKey);
                if (expire>=160){
                    log.info("coriId已经存在,不需要重新生成");
                    return;
                }else {
                    log.info("准备生成or替换{}的Corid",maerskOrderDetail.getId());
                    try {
                        productCorid(1,maerskOrderDetail,redisKey);
                    } catch (IOException e) {
                        throw new RuntimeException(e);
                    } catch (InterruptedException e) {
                        throw new RuntimeException(e);
                    }
                }
            });
        }
    }

    private void productCorid(int retryCount, MaerskOrderDetails2 maerskOrderDetail, String redisKey) throws IOException, InterruptedException {
        String baseCommand= Objects.requireNonNull(redisTemplate2.opsForValue().get("coridCommand:" + maerskOrderDetail.getId())).toString();
        log.info("corid命令:{}",baseCommand);
        redisKey=redisKey.replace("{account}",maerskOrderDetail.getAccount()).replace("{id}","MAERSK_BOOK_"+maerskOrderDetail.getId());
        ProcessBuilder processBuilder = new ProcessBuilder("bash", "-c", baseCommand);
        Process process = processBuilder.start();
        log.info("开始获取coriId...", baseCommand);
        boolean finished = process.waitFor(21, java.util.concurrent.TimeUnit.SECONDS);
        if (!finished) {
            //摧毁线程+更新数据库
            process.destroy(); // kill the process if it's not finished within the timeout
            switch (retryCount) {
                case 1:
                    log.info("{}:coriId脚本第一次执行超时失败",maerskOrderDetail.getId());
                    break;
                case 2:
                    log.info("{}:coriId脚本第二次执行超时失败",maerskOrderDetail.getId());
                    break;
                case 3:
                    log.info("{}:coriId脚本第三次执行超时失败",maerskOrderDetail.getId());
                    break;
                case 4:
                    log.info("{}:coriId脚本第四次执行超时失败",maerskOrderDetail.getId());
                    break;
                case 5:
                    log.info("{}:coriId脚本第五次执行超时失败",maerskOrderDetail.getId());
                    break;
                case 6:
                    log.info("{}:coriId脚本第六次执行超时失败",maerskOrderDetail.getId());
                    break;
                case 7:
                    log.info("{}:coriId脚本第七次执行超时失败",maerskOrderDetail.getId());
                    break;
                case 8:
                    log.info("{}:coriId脚本第八次执行超时失败",maerskOrderDetail.getId());
                    break;
                default:
                    log.info("Retry count exceeds the maximum limit of 8");
                    break;
            }
            //生成失败,重试
            if (retryCount<=8){
                switch (retryCount) {
                    case 1:
                        log.info("{}:coriId脚本第一次执行超时失败,重试",maerskOrderDetail.getId());
                        break;
                    case 2:
                        log.info("{}:coriId脚本第二次执行超时失败,重试",maerskOrderDetail.getId());
                        break;
                    case 3:
                        log.info("{}:coriId脚本第三次执行超时失败,重试",maerskOrderDetail.getId());
                        break;
                    case 4:
                        log.info("{}:coriId脚本第四次执行超时失败,重试",maerskOrderDetail.getId());
                        break;
                    case 5:
                        log.info("{}:coriId脚本第五次执行超时失败,重试",maerskOrderDetail.getId());
                        break;
                    case 6:
                        log.info("{}:coriId脚本第六次执行超时失败,重试",maerskOrderDetail.getId());
                        break;
                    case 7:
                        log.info("{}:coriId脚本第七次执行超时失败,重试",maerskOrderDetail.getId());
                        break;
                    case 8:
                        log.info("{}:coriId脚本第八次执行超时失败,重试",maerskOrderDetail.getId());
                        break;
                    default:
                        log.info("Retry count exceeds the maximum limit of 8");
                        break;
                }
                productCorid(retryCount+1,maerskOrderDetail,redisKey);
            }else {
                log.info("{}放弃",maerskOrderDetail.getId());
            }
        }else {
            log.info("coriId命令执行完毕", Thread.currentThread().getName());
            Long expire = redisTemplate2.getExpire(redisKey);
            log.info("redisKey:{}",redisKey);
            log.info("expire:{}",expire);
            if (expire>=160){
                //更新
                switch (retryCount) {
                    case 1:
                        log.info("{}成功生成or替换corid",maerskOrderDetail.getId());
                        break;
                    case 2:
                        log.info("{}成功生成or替换corid",maerskOrderDetail.getId());
                        break;
                    case 3:
                        log.info("{}成功生成or替换corid",maerskOrderDetail.getId());
                        break;
                    case 4:
                        log.info("{}成功生成or替换corid",maerskOrderDetail.getId());
                        break;
                    case 5:
                        log.info("{}成功生成or替换corid",maerskOrderDetail.getId());
                        break;
                    case 6:
                        log.info("{}成功生成or替换corid",maerskOrderDetail.getId());
                        break;
                    case 7:
                        log.info("{}成功生成or替换corid",maerskOrderDetail.getId());
                        break;
                    case 8:
                        log.info("{}成功生成or替换corid",maerskOrderDetail.getId());
                        break;
                    default:
                        log.info("Retry count exceeds the maximum limit of 8");
                        break;
                }
            }else {
                //生成失败,重试
                if (retryCount<9){
                    switch (retryCount) {
                        case 1:
                            log.info("coriId脚本第一次执行失败,重试");
                            break;
                        case 2:
                            log.info("coriId脚本第二次执行失败,重试");
                            break;
                        case 3:
                            log.info("coriId脚本第三次执行失败,重试");
                            break;
                        case 4:
                            log.info("coriId脚本第四次执行失败,重试");
                            break;
                        case 5:
                            log.info("coriId脚本第五次执行失败,重试");
                            break;
                        case 6:
                            log.info("coriId脚本第六次执行失败,重试");
                            break;
                        case 7:
                            log.info("coriId脚本第七次执行失败,重试");
                            break;
                        case 8:
                            log.info("coriId脚本第八次执行失败,重试");
                            break;
                        default:
                            log.info("Retry count exceeds the maximum limit of 8");
                            break;
                    }
                    productCorid(retryCount+1,maerskOrderDetail,redisKey);
                }else {
                    log.info("{}放弃",maerskOrderDetail.getId());
                }
            }
        }
    }
}

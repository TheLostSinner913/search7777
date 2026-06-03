package com.maersk.rabbitMQ;

import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * 集装箱价格存储工具类
 * 负责将不同类型集装箱(20GP, 40GP, 40HQ)的价格信息存储到Redis中
 */
@Slf4j
@Component
public class ContainerPriceStorage {

    @Autowired
    @Qualifier("redisTemplate3")
    private RedisTemplate<Object, Object> redisTemplate3;

    private static final DateTimeFormatter DATE_TIME_FORMATTER = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    /**
     * 集装箱类型常量
     */
    public static final String TYPE_20GP = "20GP";
    public static final String TYPE_40GP = "40GP";
    public static final String TYPE_40HQ = "40HQ";

    /**
     * Hash字段常量
     */
    private static final String CURRENT_PRICE = "current_price";
    private static final String FIRST_NON_ZERO_PRICE = "first_non_zero_price";
    private static final String FIRST_PRICE_DATE = "first_price_date";
    private static final String LAST_UPDATE_TIME = "last_update_time";
    private static final String VESSEL_VOYAGE = "vessel_voyage";

    /**
     * 存储特定集装箱类型的价格信息
     *
     * @param containerType 集装箱类型 (20GP, 40GP, 40HQ)
     * @param pol 起始港
     * @param pod 目的港
     * @param etd 船期
     * @param price 价格
     * @param vesselVoyage 船名航次
     * @return 是否为新记录或价格变更
     */
    public boolean storeContainerTypePrice(String containerType, String pol, String pod, String etd, Integer price, String vesselVoyage) {
        String redisKey = generateContainerRedisKey(containerType, pol, pod, etd);
        boolean isChanged = false;

        // 当前时间
        String now = LocalDateTime.now().format(DATE_TIME_FORMATTER);

        // 检查键是否存在
        Boolean keyExists = redisTemplate3.hasKey(redisKey);

        if (Boolean.TRUE.equals(keyExists)) {
            // 键存在，更新当前价格
            Integer currentPrice = (Integer) redisTemplate3.opsForHash().get(redisKey, CURRENT_PRICE);

            // 价格有变更时才更新
            if (currentPrice == null || !currentPrice.equals(price)) {
                log.info("集装箱{}价格更新: {}_{}_{}从{}变为{}",
                        containerType, pol, pod, etd, currentPrice, price);

                // 更新当前价格和最后更新时间
                redisTemplate3.opsForHash().put(redisKey, CURRENT_PRICE, price);
                redisTemplate3.opsForHash().put(redisKey, LAST_UPDATE_TIME, now);

                // 如果是非零价格且当前没有记录第一个非零价格，则设置第一个非零价格
                if (price > 0 && redisTemplate3.opsForHash().get(redisKey, FIRST_NON_ZERO_PRICE) == null) {
                    redisTemplate3.opsForHash().put(redisKey, FIRST_NON_ZERO_PRICE, price);
                    redisTemplate3.opsForHash().put(redisKey, FIRST_PRICE_DATE, now);
                }

                // 更新船名航次，如果提供了的话
                if (vesselVoyage != null) {
                    redisTemplate3.opsForHash().put(redisKey, VESSEL_VOYAGE, vesselVoyage);
                }

                isChanged = true;
            }
        } else {
            // 键不存在，创建新记录
            Map<Object, Object> priceMap = new HashMap<>();
            priceMap.put(CURRENT_PRICE, price);
            priceMap.put(LAST_UPDATE_TIME, now);

            // 如果是非零价格，设置第一个非零价格
            if (price > 0) {
                priceMap.put(FIRST_NON_ZERO_PRICE, price);
                priceMap.put(FIRST_PRICE_DATE, now);
            }

            // 如果提供了船名航次，也存储
            if (vesselVoyage != null) {
                priceMap.put(VESSEL_VOYAGE, vesselVoyage);
            }

            redisTemplate3.opsForHash().putAll(redisKey, priceMap);
            log.info("新增集装箱{}价格记录: {}_{}_{} = {}",
                    containerType, pol, pod, etd, price);

            isChanged = true;
        }

        // 设置过期时间为30天
        redisTemplate3.expire(redisKey, 30, TimeUnit.DAYS);

        return isChanged;
    }

    /**
     * 获取特定集装箱类型的当前价格
     */
    public Integer getCurrentPrice(String containerType, String pol, String pod, String etd) {
        String redisKey = generateContainerRedisKey(containerType, pol, pod, etd);
        Object value = redisTemplate3.opsForHash().get(redisKey, CURRENT_PRICE);
        return value != null ? (Integer) value : null;
    }

    /**
     * 获取特定集装箱类型的首次非零价格
     */
    public Integer getFirstNonZeroPrice(String containerType, String pol, String pod, String etd) {
        String redisKey = generateContainerRedisKey(containerType, pol, pod, etd);
        Object value = redisTemplate3.opsForHash().get(redisKey, FIRST_NON_ZERO_PRICE);
        return value != null ? (Integer) value : null;
    }

    /**
     * 生成集装箱类型特定的Redis键
     */
    private String generateContainerRedisKey(String containerType, String pol, String pod, String etd) {
        String etdOnlyDay = etd.contains(" ") ? etd.split(" ")[0] : etd;
        return String.format("%s:%s:%s:%s", containerType, pol, pod, etdOnlyDay);
    }
}

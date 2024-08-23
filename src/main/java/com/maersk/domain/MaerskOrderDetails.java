package com.maersk.domain;

import com.baomidou.mybatisplus.annotation.TableName;
import com.baomidou.mybatisplus.annotation.IdType;
import java.time.LocalDateTime;
import com.baomidou.mybatisplus.annotation.TableId;
import java.io.Serializable;
import lombok.Data;
import lombok.EqualsAndHashCode;
import lombok.experimental.Accessors;

/**
 * <p>
 * 
 * </p>
 *
 * @author LDQ
 * @since 2024-07-15
 */
@Data
@EqualsAndHashCode(callSuper = false)
@Accessors(chain = true)
@TableName("maersk_order_details")
public class MaerskOrderDetails implements Serializable {

    private static final long serialVersionUID = 1L;

    private Long id;

    private Long rangePriceId;

    private Integer count;

    private Integer det;

    private String username;

    private String nickName;

    private Integer status;

    private String insideIp;

    private String outsideIp;

    private String bookingNumber;

    private Long userId;

    private LocalDateTime createTime;

    private LocalDateTime updateTime;

    /**
     * 最终成交价
     */
    private Integer transactionPrice;

    private String log;


}

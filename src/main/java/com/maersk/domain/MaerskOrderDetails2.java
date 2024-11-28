package com.maersk.domain;

import com.baomidou.mybatisplus.annotation.TableName;
import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableId;
import java.time.LocalDateTime;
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
 * @since 2024-11-18
 */
@Data
@EqualsAndHashCode(callSuper = false)
@Accessors(chain = true)
@TableName("maersk_order_details2")
public class MaerskOrderDetails2 implements Serializable {

    private static final long serialVersionUID = 1L;

    @TableId(value = "id", type = IdType.AUTO)
    private Long id;

    /**
     * 0:未开始 1:进行中 2:下单完成
     */
    private Integer status;

    private Long orderId;

    private Integer boxCount;

    private Integer det;

    private String account;

    private String password;

    private String insideIp;

    private String outsideIp;

    private String bookingNumber;

    private Integer transactionPrice;

    private LocalDateTime createTime;

    private LocalDateTime updateTime;

    private String log;

    private String contractNumber;

    /**
     * 备用coriId
     */
    private String cId;


}

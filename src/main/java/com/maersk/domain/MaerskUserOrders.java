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
@TableName("maersk_user_orders")
public class MaerskUserOrders implements Serializable {

    private static final long serialVersionUID = 1L;

    private Long orderId;

    private Integer userId;

    private String polPod;

    private String quanjiPolPod;

    private String shipName;

    private String etd;

    private String mode;

    private LocalDateTime createTime;

    private Integer status;

    private String speedBegin;

    private String speedEnd;

    private Integer booking;

    private Integer frequency;

    private Boolean isAgent;

    private Boolean isNvocc;


}

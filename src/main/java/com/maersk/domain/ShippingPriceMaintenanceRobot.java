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
 * @since 2025-04-16
 */
@Data
@EqualsAndHashCode(callSuper = false)
@Accessors(chain = true)
@TableName("shipping_price_maintenance_robot")
public class ShippingPriceMaintenanceRobot implements Serializable {

    private static final long serialVersionUID = 1L;

    @TableId(value = "id", type = IdType.AUTO)
    private Long id;

    /**
     * 航线:欧洲
     */
    private String routeLine;

    private String pol;

    private String polTerminal;

    private String pod;

    private String podTerminal;

    /**
     * 船东
     */
    private String carrier;

    /**
     * 箱型
     */
    private String containerType;

    private LocalDateTime etd;

    /**
     * 航程
     */
    private Integer transitTime;

    /**
     * 抵港日期
     */
    private LocalDateTime eta;

    private String vesselName;

    private String voyage;

    /**
     * 是否直航
     */
    private Boolean rank;

    private Integer det;

    private Integer dem;

    private Integer dnd;

    /**
     * 基本海运费及其附加费
     */
    private String basicSeaFreightAndSurcharges;

    /**
     * 推荐原因
     */
    private String reason;

    private LocalDateTime createTime;

    private LocalDateTime updateTime;

    private String quoteBy;

    private String updateBy;

    /**
     * 逻辑删除false 未删除 true删除
     */
    private Boolean deleted;

    /**
     * 是否启用 true启用/false禁用
     */
    private Boolean enable;


}

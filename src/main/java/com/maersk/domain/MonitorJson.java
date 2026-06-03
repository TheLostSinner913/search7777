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
 * @since 2024-07-16
 */
@Data
@EqualsAndHashCode(callSuper = false)
@Accessors(chain = true)
@TableName("monitor_json")
public class MonitorJson implements Serializable {

    private static final long serialVersionUID = 1L;

    @TableId(value = "id", type = IdType.AUTO)
    private Long id;

    private String carrier;

    private String json;

    private String polCode;

    private String podCode;

    private String pol;
    private String pod;

    private String vesselVovage;
    private String vesselTwo;
    private String vesselThree;
    private Boolean firstMoney;

    private String cntrType;

    private String etd;

    private String polMode;

    private String podMode;

    private Integer baseOceanFeeAndCharges;

    private LocalDateTime createTime;

    private String priceOwner;


}

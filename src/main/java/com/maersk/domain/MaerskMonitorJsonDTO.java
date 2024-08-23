package com.maersk.domain;

import com.baomidou.mybatisplus.annotation.TableName;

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
 * @since 2024-07-15
 */
@Data
@EqualsAndHashCode(callSuper = false)
@Accessors(chain = true)
@TableName("maersk_monitor_json")
public class MaerskMonitorJsonDTO implements Serializable {

    private static final long serialVersionUID = 1L;

    private Long id;

    private String pol;

    private String pod;

    private String vesselVovage;

    private String cntrType;

    private String json;

    private String leaveTime;

    private Double baseOceanFeeAndCharges;

    private Integer status;

    private LocalDateTime searchTime;

    private String mode;


}

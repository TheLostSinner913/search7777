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
@TableName("maersk_team_orders2")
public class MaerskTeamOrders2 implements Serializable {

    private static final long serialVersionUID = 1L;

    @TableId(value = "id", type = IdType.AUTO)
    private Long id;

    private Integer teamId;

    private Integer userId;

    private Integer status;

    private String pol;

    private String pod;

    private String polCode;

    private String podCode;

    private String polMode;

    private String podMode;

    private String etd;

    private String etdRange;

    private String vesselVoyage;

    private String productName;

    private Integer firstPrice;

    private Integer maxPrice;

    private String cntrType;

    /**
     * 是否甩柜
     */
    private Boolean surrender;
    private Boolean forceSurrender;


    private String beginTime;

    private String stopTime;

    private LocalDateTime createTime;

    private LocalDateTime updateTime;

    private Integer portId;

    private Boolean isAgent;

    private Boolean isNvocc;

    /**
     * 急速开关
     */
    private Boolean speedButton;

    /**
     * 频率 0.5
     */
    private String frequency;

    /**
     * 用于延迟消息判断执行逻辑
     */
    private Boolean flag;

    private Integer deleted;

    private Integer groupId;
}

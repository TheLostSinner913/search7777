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
 * 马士基监控子表
 * </p>
 *
 * @author LDQ
 * @since 2024-07-31
 */
@Data
@EqualsAndHashCode(callSuper = false)
@Accessors(chain = true)
@TableName("maersk_monitor_details")
public class MaerskMonitorDetails implements Serializable {

    private static final long serialVersionUID = 1L;

    @TableId(value = "id", type = IdType.AUTO)
    private Integer id;

    /**
     * mian表的逻辑外键
     */
    private Integer mainId;

    /**
     * 船名航次
     */
    private String vesselVoyage;
    //1仅监控 2监控并下单
    private Integer detailsStatus;

    private String etd;

    private Integer price;

    private LocalDateTime createTime;

    private LocalDateTime updateTime;


}

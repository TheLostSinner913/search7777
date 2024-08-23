package com.maersk.domain;

import com.baomidou.mybatisplus.annotation.TableName;
import com.baomidou.mybatisplus.annotation.IdType;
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
 * @since 2024-07-31
 */
@Data
@EqualsAndHashCode(callSuper = false)
@Accessors(chain = true)
@TableName("maersk_monitor_main")
public class MaerskMonitorMain implements Serializable {

    private static final long serialVersionUID = 1L;

    @TableId(value = "id", type = IdType.AUTO)
    private Integer id;

    private Integer teamId;

    /**
     * 1仅监控/2有下单任务
     */
    private Integer status;

    /**
     * 起始港(全集)
     */
    private String polQuanji;

    /**
     * 目的港(全集)
     */
    private String podQuanji;

    /**
     * 起始港五字码
     */
    private String polCode;

    private String polMode;

    /**
     * 目的港五字码
     */
    private String podCode;

    private String podMode;

    /**
     * 最新低价
     */
    private Integer newPriceLow;

    /**
     * 价格变动
     */
    private Integer priceChange;

    /**
     * 箱型
     */
    private String cntrType;

    /**
     * 欧线/美线
     */
    private String routeSort;

    /**
     * 0_2_4
     */
    private String etdBegin;
    private String etdEnd;

    private String frequency;

    private Boolean speedButton;


}

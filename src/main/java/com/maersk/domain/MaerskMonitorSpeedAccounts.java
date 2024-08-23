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
 * @since 2024-07-15
 */
@Data
@EqualsAndHashCode(callSuper = false)
@Accessors(chain = true)
@TableName("maersk_monitor_speed_accounts")
public class MaerskMonitorSpeedAccounts implements Serializable {

    private static final long serialVersionUID = 1L;

    @TableId(value = "id", type = IdType.AUTO)
    private Integer id;

    private Integer userId;

    private String insideIp;

    private String outsideIp;

    private String username;

    private String password;

    private Boolean status;

    private LocalDateTime updateTime;

    /**
     * 日志
     */
    private String log;

    /**
     * 是否超载
     */
    private Boolean overLoad;


}

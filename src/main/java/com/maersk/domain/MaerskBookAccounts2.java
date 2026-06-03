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
 * @since 2024-11-28
 */
@Data
@EqualsAndHashCode(callSuper = false)
@Accessors(chain = true)
@TableName("maersk_book_accounts2")
public class MaerskBookAccounts2 implements Serializable {

    private static final long serialVersionUID = 1L;

    @TableId(value = "id", type = IdType.AUTO)
    private Integer id;

    private Integer sort;

    private String name;

    private Long teamId;

    private Long userId;

    private String business;

    private String username;

    /**
     * 同时下单的账号占用个数
     */
    private Integer occupy;

    private String password;

    private Boolean status;

    private LocalDateTime createTime;

    private LocalDateTime updateTime;

    private Integer log;


}

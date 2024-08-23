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
 * @since 2024-07-15
 */
@Data
@EqualsAndHashCode(callSuper = false)
@Accessors(chain = true)
@TableName("vessel_maersk_pod_param")
public class VesselMaerskPodParam implements Serializable {

    private static final long serialVersionUID = 1L;

    private Integer podId;

    private String podCode;

    private String podNameEnCy1;

    private Integer podNeedSearchCy1;

    private String podNameEnCy2;

    private Integer podNeedSearchCy2;

    private String podNameEnSd1;

    private Integer podNeedSearchSd1;

    private String podNameEnSd2;

    private Integer podNeedSearchSd2;

    private String podNameEnSd3;

    private Integer podNeedSearchSd3;

    private String podNameEnSd4;

    private Integer podNeedSearchSd4;

    private String podNameEnSd5;

    private Integer podNeedSearchSd5;

    private String podCodeMapping;

    private String codeCrawler;


}

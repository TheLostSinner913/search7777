package com.maersk.mapper;

import com.maersk.domain.VesselMaerskPodParam;
import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import org.apache.ibatis.annotations.Param;

/**
 * <p>
 *  Mapper 接口
 * </p>
 *
 * @author LDQ
 * @since 2024-07-15
 */
public interface VesselMaerskPodParamMapper extends BaseMapper<VesselMaerskPodParam> {

    VesselMaerskPodParam getEnName(@Param("podCoded") String podCoded);

    VesselMaerskPodParam getCode(String podName);
}

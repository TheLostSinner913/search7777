package com.maersk.service.impl;

import com.baomidou.mybatisplus.core.conditions.query.QueryWrapper;
import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.maersk.domain.MaerskMonitorStatusInfo;
import com.maersk.mapper.MaerskMonitorStatusInfoMapper;
import com.maersk.service.IMaerskMonitorStatusInfoService;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import org.springframework.stereotype.Service;

/**
 * <p>
 *  服务实现类
 * </p>
 *
 * @author LDQ
 * @since 2024-07-15
 */
@Service
public class MaerskMonitorStatusInfoServiceImpl extends ServiceImpl<MaerskMonitorStatusInfoMapper, MaerskMonitorStatusInfo> implements IMaerskMonitorStatusInfoService {

    public MaerskMonitorStatusInfo getByUniqueKeys(String polCode, String podCode, String cntrType, String mode, String vesselVoyage, Integer frequency) {
        QueryWrapper<MaerskMonitorStatusInfo> queryWrapper = new QueryWrapper<>();
        queryWrapper.eq("pol_code", polCode)
                .eq("pod_code", podCode)
                .eq("cntr_type", cntrType)
                .eq("mode", mode)
                .eq("frequency", frequency)
                .eq("vessel_voyage", vesselVoyage);
        return this.getOne(queryWrapper);

    }

    public MaerskMonitorStatusInfo getByUniqueKeys2(String polCode, String podCode, String cntrType, String mode, Integer frequency) {
        MaerskMonitorStatusInfo maerskMonitorStatusInfo = baseMapper.selectOne(Wrappers.<MaerskMonitorStatusInfo>lambdaQuery()
                .eq(MaerskMonitorStatusInfo::getPolCode, polCode)
                .eq(MaerskMonitorStatusInfo::getPodCode, podCode)
                .eq(MaerskMonitorStatusInfo::getCntrType, cntrType)
                .eq(MaerskMonitorStatusInfo::getMode, mode)
                .eq(MaerskMonitorStatusInfo::getFrequency, frequency));
        return maerskMonitorStatusInfo;
    }
}

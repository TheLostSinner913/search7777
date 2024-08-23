package com.maersk.service.impl;

import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.maersk.domain.MaerskMonitorJsonDTO;
import com.maersk.mapper.MaerskMonitorJsonMapper;
import com.maersk.service.IMaerskMonitorJsonService;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import org.springframework.stereotype.Service;

import java.sql.Date;
import java.util.List;

/**
 * <p>
 *  服务实现类
 * </p>
 *
 * @author LDQ
 * @since 2024-07-15
 */
@Service
public class MaerskMonitorJsonServiceImpl extends ServiceImpl<MaerskMonitorJsonMapper, MaerskMonitorJsonDTO> implements IMaerskMonitorJsonService {

    public MaerskMonitorJsonDTO getLastSearch(String departure, String destination, String ship, String cntrType) {
        MaerskMonitorJsonDTO maerskMonitorJsonDTO = baseMapper.selectOne(Wrappers.<MaerskMonitorJsonDTO>lambdaQuery()
                .eq(MaerskMonitorJsonDTO::getVesselVovage, ship).eq(MaerskMonitorJsonDTO::getPol, departure)
                .eq(MaerskMonitorJsonDTO::getCntrType, cntrType)
                .eq(MaerskMonitorJsonDTO::getPod, destination).orderByDesc(MaerskMonitorJsonDTO::getSearchTime)
                .last("limit 1"));
        return maerskMonitorJsonDTO;
    }


    public MaerskMonitorJsonDTO searchBooking(String pol, String pod, String cntrType, Double maxPrice, Date time1, Date time2, String vessel_voyage) {
        List<MaerskMonitorJsonDTO> maerskMonitorJsonDTOS = baseMapper.selectList(Wrappers.<MaerskMonitorJsonDTO>lambdaQuery().eq(MaerskMonitorJsonDTO::getPol, pol)
                .eq(MaerskMonitorJsonDTO::getPod, pod)
                .eq(MaerskMonitorJsonDTO::getCntrType, cntrType)
                .le(MaerskMonitorJsonDTO::getBaseOceanFeeAndCharges, maxPrice)
                .eq(MaerskMonitorJsonDTO::getVesselVovage, vessel_voyage)
                .between(MaerskMonitorJsonDTO::getLeaveTime, time1, time2)
                .orderByDesc(MaerskMonitorJsonDTO::getSearchTime));
        if (maerskMonitorJsonDTOS.size() == 0) {
            return null;
        }
        return maerskMonitorJsonDTOS.get(0);
    }

    public Double getMinPrice(String vesselInfo, String cntrType, String pol, String pod) {
        MaerskMonitorJsonDTO result = baseMapper.selectOne(Wrappers.<MaerskMonitorJsonDTO>lambdaQuery()
                .eq(MaerskMonitorJsonDTO::getVesselVovage, vesselInfo)
                .eq(MaerskMonitorJsonDTO::getPol, pol)
                .eq(MaerskMonitorJsonDTO::getPod, pod)
                .eq(MaerskMonitorJsonDTO::getCntrType, cntrType)
                .ne(MaerskMonitorJsonDTO::getBaseOceanFeeAndCharges, 0)
                .orderByAsc(MaerskMonitorJsonDTO::getBaseOceanFeeAndCharges)
                .last("LIMIT 1"));
        return result != null ? result.getBaseOceanFeeAndCharges() : null;
    }
}

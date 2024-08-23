package com.maersk.service.impl;

import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.maersk.domain.MaerskMonitorDetails;
import com.maersk.mapper.MaerskMonitorDetailsMapper;
import com.maersk.service.IMaerskMonitorDetailsService;
import org.springframework.stereotype.Service;

@Service
public class MaerskMonitorDetailsServiceImpl extends ServiceImpl<MaerskMonitorDetailsMapper, MaerskMonitorDetails> implements IMaerskMonitorDetailsService {
}

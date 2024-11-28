package com.maersk.service.impl;

import com.maersk.domain.JobInfo;
import com.maersk.mapper.JobInfoMapper;
import com.maersk.service.IJobInfoService;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import org.springframework.stereotype.Service;

/**
 * <p>
 *  服务实现类
 * </p>
 *
 * @author LDQ
 * @since 2024-11-27
 */
@Service
public class JobInfoServiceImpl extends ServiceImpl<JobInfoMapper, JobInfo> implements IJobInfoService {

}

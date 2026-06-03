package com.maersk.controller;

import com.alibaba.fastjson.JSON;
import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.maersk.domain.AddContractSearchJob;
import com.maersk.domain.VesselMaerskPolParam;
import com.maersk.powerJob.PowerJobUtils;
import com.maersk.service.impl.VesselMaerskPodParamServiceImpl;
import com.maersk.service.impl.VesselMaerskPolParamServiceImpl;
import com.maersk.utils.MyUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

import java.util.HashMap;
import java.util.Map;

@RestController
public class ContractBookController {
    @Autowired
    private VesselMaerskPolParamServiceImpl vesselMaerskPolParamService;
    @Autowired
    private VesselMaerskPodParamServiceImpl vesselMaerskPodParamService;
    @Autowired
    private PowerJobUtils powerJobUtils;

    @PostMapping("/addContractSearchJob")
    public String addContractSearchJob(@RequestBody AddContractSearchJob addContractSearchJob) {
        // 这里可以添加处理逻辑
        String contractNumber = addContractSearchJob.getPriceOwner();
        Boolean chemical = addContractSearchJob.getChemical();
        String polMSK = addContractSearchJob.getPolMSK();
        String podMSK = addContractSearchJob.getPodMSK();
        String cntrTypeByJihe = addContractSearchJob.getCntrType();
        String cntrTypeByMSK = MyUtils.mapCntrTypeByMSK(cntrTypeByJihe);
        String polCode=null;
        VesselMaerskPolParam polOne = vesselMaerskPolParamService.getOne(Wrappers.<VesselMaerskPolParam>lambdaQuery().eq(VesselMaerskPolParam::getPolNameEn, polMSK));
        if (polOne == null) {
            return "Pol not found";
        }else {
            polCode=polOne.getPolCode();
        }

        String podCode = vesselMaerskPodParamService.getCode(podMSK);
        if (podCode == null) {
            return "Pod not found";
        }
        String basicCommand="cd /root/scripts/jihe-crawler-node && node src/crawler/msk/owner_query.js --id={id} --account={account} --pwd={pwd} --cargoWeight={cargoWeight} --departure={departure} --destination={destination} --containerType={containerType} --isNOR=false --maerskServiceMode=CY --day={day} --isChemical={chemical} --quantity=1 --contractNumber={contractNumber} --verify=false";
        basicCommand=basicCommand.replace("{departure}",polMSK).replace("{destination}",podMSK)
                .replace("{containerType}",cntrTypeByMSK)
                .replace("{chemical}",chemical.toString())
                .replace("{contractNumber}",contractNumber);
        Map<String,Object>hm=new HashMap<>();
        hm.put("polCode", polCode);
        hm.put("podCode", podCode);
        hm.put("contractNumber",contractNumber);
        hm.put("cntrType", cntrTypeByJihe);
        hm.put("command", basicCommand);
        hm.put("teamId","74");
        String jsonMapString = JSON.toJSONString(hm);
        boolean jobSpecifyNew = PowerJobUtils.createJobSpecifyNew(contractNumber + "_" + polCode + "_" + podCode + "_" + cntrTypeByJihe, "74", jsonMapString, 1L, "60000", "com.maersk.powerJob.MaerskContractSearchProcessor", 0);
        if (jobSpecifyNew){
            return "Contract search job added successfully";
        }else {
            return "Failed to add contract search job";
        }

    }
}

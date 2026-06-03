package com.maersk.domain;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@AllArgsConstructor
@NoArgsConstructor
public class AddContractSearchJob {
    private String priceOwner;
    private String polMSK;
    private String podMSK;
    private String cntrType;
    private Boolean chemical;
}

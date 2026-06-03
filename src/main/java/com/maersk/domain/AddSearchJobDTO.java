package com.maersk.domain;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.PrimitiveIterator;

@Data
@AllArgsConstructor
@NoArgsConstructor
public class AddSearchJobDTO {
    private String polMSK;
    private String podMSK;
    private String cntrType;
    private Integer week;
    private Integer quantity;
}

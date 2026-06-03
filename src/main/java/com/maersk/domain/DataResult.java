package com.maersk.domain;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@AllArgsConstructor
@NoArgsConstructor
public class DataResult {
    private String routeScheduleId;
    private String availabilityStatus;
    private String contractNumber;
    private String originDepartureDatetime;
}

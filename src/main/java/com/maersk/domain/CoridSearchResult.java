package com.maersk.domain;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.List;

@Data
@AllArgsConstructor
@NoArgsConstructor
public class CoridSearchResult {
    private String index;
    private String vesselName;
    private String voyageNumber;
    private String fromLocationDate;
    private Integer price;
}

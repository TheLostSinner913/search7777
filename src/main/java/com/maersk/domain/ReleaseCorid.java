package com.maersk.domain;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@AllArgsConstructor
@NoArgsConstructor
public class ReleaseCorid {
    private Integer id;
    private String account;
    private String corid;
    private String uid;
}

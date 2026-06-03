package com.maersk.domain;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@AllArgsConstructor
@NoArgsConstructor
public class ReceiveSearchResult {
    private String uid;
    private String pol;
    private String pod;
    private Long consumeTime;
    private String result;
}

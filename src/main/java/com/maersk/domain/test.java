package com.maersk.domain;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.List;

@Data
@AllArgsConstructor
@NoArgsConstructor
public class test {
    private String uid;
    private String pol;
    private String pod;
    private List<MaerskPriceDetails> result;
}

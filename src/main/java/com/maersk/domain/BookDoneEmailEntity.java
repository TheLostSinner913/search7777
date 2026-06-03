package com.maersk.domain;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@AllArgsConstructor
@NoArgsConstructor
public class BookDoneEmailEntity {
    private String email;
    private String pol;
    private String pod;
    private String boxCount;
    private String cntrType;
    private String Account;
    private String price;
    private String det;
    private String etd;
    private String bn;
    private String shipName;
    private String costumerNumber;
}

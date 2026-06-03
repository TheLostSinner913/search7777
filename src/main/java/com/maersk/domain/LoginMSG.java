package com.maersk.domain;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class LoginMSG {
    private Integer id;
    private String username;
    private String password;
    private String command;
}

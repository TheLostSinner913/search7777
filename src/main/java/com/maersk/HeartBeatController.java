package com.maersk;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class HeartBeatController {
    @GetMapping("/heartbeat")
    public String heartbeat() {
        return "success";
    }
}

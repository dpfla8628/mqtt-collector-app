package com.iris.partners.mqttcollector.model;

import java.sql.Timestamp;
import java.util.Date;

import lombok.Getter;
import lombok.Setter;

@Setter
@Getter
public class BmsInfo {
    private String deviceId;
    private String swVer1;  // S/W Ver1
    private String swVer2;  // S/W Ver2
    private String swVer3;  // S/W Ver3
    private Timestamp collectDatetime; // 수집 일시
    private String vehicleId;       // 차량 시리얼 번호
}

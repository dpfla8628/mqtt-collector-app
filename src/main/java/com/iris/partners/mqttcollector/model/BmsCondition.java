package com.iris.partners.mqttcollector.model;

import java.sql.Timestamp;

import lombok.Getter;
import lombok.Setter;

@Setter
@Getter
public class BmsCondition {

    private String deviceId;
    private Timestamp collectDatetime;
    private Double lat;
    private Double lon;
    private Integer opMode;
    private Integer sysMode;
    private Integer uniPosi;
    private Integer fuelLv;
    private Double sog;
    private String pbData;
    private Double pbPrg;
    private Integer pbEst;
    private String alertM;
    private String vehicleId;       // 차량 시리얼 번호
}

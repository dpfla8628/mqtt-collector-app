package com.iris.partners.mqttcollector.model;

import java.sql.Timestamp;

import lombok.Getter;
import lombok.Setter;

@Setter
@Getter
public class BmsLog {
    private String deviceId;
    private Timestamp collectDatetime;
    private Integer errCode;
    private Float egTime;
    private Integer egRpm;
    private Float roll;
    private Float pitch;
    private Float fuelCons;
    private Float osideTemp;
    private Float slamPre; // Optional (UGM 모델만 존재)
    private Integer quality;
    private Integer headType;
    private Integer numSv;
    private Float age;
    private Float hdop;
    private Float btVolt;
    private Integer egWtemp;
    private Float mowTime;
    private Integer sterIns;
    private Integer sterFb;
    private Integer trvIns;
    private Integer trvFb;
    private Double wkArea; // Optional (ULM 모델만 존재)
    private Float reelMt; // Optional (ULM 모델만 존재)
    private Integer sootPerc; // Optional (ULM 모델만 존재)
    private Float egHyd; // Optional (ULM 모델만 존재)
    private Integer egDmtorq; // Optional (ULM 모델만 존재)
    private Integer egTorq; // Optional (ULM 모델만 존재)
    private Integer egLfac; // Optional (ULM 모델만 존재)
    private Integer egAcel1; // Optional (ULM 모델만 존재)
    private Integer egDmrpm; // Optional (ULM 모델만 존재)
    private Float egFuelcons; // Optional (ULM 모델만 존재)
    private Float egThtop; // Optional (ULM 모델만 존재)
    private Integer egBoost; // Optional (ULM 모델만 존재)
    private Integer inmTemp; // Optional (ULM 모델만 존재)
    private Integer atmsPress; // Optional (ULM 모델만 존재)
    private Integer inairTemp; // Optional (ULM 모델만 존재)
    private Integer railPress; // Optional (ULM 모델만 존재)
    private Float inairVol; // Optional (ULM 모델만 존재)
    private Float docTemp; // Optional (ULM 모델만 존재)
    private Float dpfTemp1; // Optional (ULM 모델만 존재)
    private Float dpfDifp; // Optional (ULM 모델만 존재)
    private Float dpfTemp2; // Optional (ULM 모델만 존재)
    private Integer dpfLv; // Optional (ULM 모델만 존재)
    private String dpfSt; // Optional (ULM 모델만 존재)
    private String regSt; // Optional (ULM 모델만 존재)
    private String regSw; // Optional (ULM 모델만 존재)
    private String vehicleId;       // 차량 시리얼 번호
}
package com.iris.partners.mqttcollector.mapper;
import com.iris.partners.mqttcollector.model.BmsCondition;
import com.iris.partners.mqttcollector.model.BmsInfo;
import com.iris.partners.mqttcollector.model.BmsLog;

import java.util.List;

import org.apache.ibatis.annotations.Mapper;
@Mapper
public interface MqttCollectorMapper {

    void insertBmsCondition(List<BmsCondition> bmsConditions);
    void insertBmsInfo(List<BmsInfo> bmsCondition);
    void insertBmsLog(List<BmsLog> bmsCondition);
}

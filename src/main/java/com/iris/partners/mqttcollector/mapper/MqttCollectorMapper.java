package com.iris.partners.mqttcollector.mapper;
import com.iris.partners.mqttcollector.model.BmsCondition;
import com.iris.partners.mqttcollector.model.BmsInfo;
import com.iris.partners.mqttcollector.model.BmsLog;

import org.apache.ibatis.annotations.Mapper;
@Mapper
public interface MqttCollectorMapper {

    void insertBmsCondition(BmsCondition bmsCondition);
    void insertBmsInfo(BmsInfo bmsCondition);
    void insertBmsLog(BmsLog bmsCondition);
}

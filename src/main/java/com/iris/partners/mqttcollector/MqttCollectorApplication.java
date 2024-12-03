package com.iris.partners.mqttcollector;

import org.mybatis.spring.annotation.MapperScan;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

import com.iris.partners.mqttcollector.service.MqttCollectorService;

@SpringBootApplication
@MapperScan("com.iris.partners.mqttcollector.mapper") // 매퍼 패키지 지정
public class MqttCollectorApplication implements CommandLineRunner {

    @Autowired
    private MqttCollectorService mqttCollectorService;

    public static void main(String[] args) {
        SpringApplication.run(MqttCollectorApplication.class, args);
    }

    @Override
    public void run(String... args) throws Exception {
        // 모니터링 시작
        mqttCollectorService.monitoring();
    }
}

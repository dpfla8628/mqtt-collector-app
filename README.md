# MQTT Collector

## 개요
MQTT 브로커로부터 토픽 데이터를 수집하고, 장비 메타데이터를 조회해 정규화한 뒤 PostgreSQL에 저장하고 Kafka로 전달하는 수집 어플리케이션입니다. 이 저장소의 목표는 **MQTT 수집기(MQTT Collector)** 자체에 집중하는 것입니다.

## 핵심 기능
- MQTT 구독 및 메시지 수신
- 장비 메타데이터 조회 및 메시지 정규화
- PostgreSQL 배치 저장
- Kafka 토픽으로 정제 데이터 전송
- 주기적 상태 로그 출력(확장 가능)

## 동작 흐름
```
MQTT 브로커 구독
        ↓
장비 메타데이터 조회
        ↓
메시지 정규화 및 집계
        ↓
PostgreSQL 저장
        ↓
Kafka 전송
```

## 요구 사항
- Java 17
- Maven

## 빌드
```bash
mvn clean package -DskipTests
```

## 실행
```bash
java -cp mqttcollector-0.0.1.jar \
  com.iris.partners.mqttcollector.MqttCollectorApplication \
  --spring.config.location=file:application.properties
```

## 설정 예시
아래는 **공개용 예시 값**입니다. 실제 환경에서는 민감 정보를 환경 변수나 안전한 설정 저장소로 분리하세요.

```properties
# application.properties (example)
server.port=8081

mybatis.mapper-locations=classpath*:mappers/**/*.xml
mybatis.type-aliases-package=com.iris.partners.mqttcollector.model

mqtt.broker=tcp://mqtt-broker.example.com:1883
mqtt.topic=#
mqtt.username=example-user
mqtt.password=example-password
mqtt.clientId=java-mqtt-client

# PostgreSQL
spring.datasource.url=jdbc:postgresql://db.example.com:5432/mqttcollector
spring.datasource.username=example_user
spring.datasource.password=example_password
spring.datasource.driver-class-name=org.postgresql.Driver

# Kafka
onevision.kafka.bootstrap-servers=kafka-broker-1:9092,kafka-broker-2:9092
onevision.kafka.topic=numeric
onevision.resource.url=resource-service.example.internal:8080

spring.kafka.bootstrap-servers=kafka-broker-1:9092,kafka-broker-2:9092
kafka.consume.group-id=mqttCollector
kafka.consume.topics.application-sync=application-sync

# 로그 경로
logging.path=/var/log/mqttcollector
```

## 데이터 포맷
### Kafka 메시지 예시
```json
{
  "name": "plugin_name",
  "fields": {
    "metric_a": 123,
    "metric_b": 45.6
  },
  "tags": {
    "device_id": "DEVICE-001",
    "collect_target": "basic"
  },
  "timestamp": "1714019600928"
}
```

### 필수 필드
- name: 플러그인명
- fields: 메트릭명 및 값
- tags: 장비 식별자 및 수집 구분 값
- timestamp: 타임스탬프(ms)

## 로그 확인
```bash
tail -100f /var/log/mqttcollector/mqtt-collector.log | grep "Message received"
```

## 공개용 문서 주의사항
- 인증서, 키 파일, 계정 정보, 인프라 주소는 저장소에 포함하지 않습니다.
- 예시 값은 테스트용 더미 값만 사용합니다.
- 실제 환경 정보는 별도 비공개 문서에서 관리하세요.

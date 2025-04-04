(참고 파일은 WIKI 확인 바람)    

# TODO
- [ ] MQTTS 처리를 위한 모듈 개발이 필요 (mqtts://)   
       tls인증서를 받아와서 보안 관련 추가 개발 필요함 (tls 인증서는 빅데이터개발2팀 손호준책임에게 요청 필요)      
       현재 개발된 모듈은 표준 MQTT(TCP) 기반으로 동작하며, MQTTS(TLS/SSL) 연결 지원은 아직 구현되어 있지않음    
  
    
- [ ] 에러 추적 로그 개발    
    1. 5분마다 상태 로그를 출력하여 시스템 상태를 확인합니다.
    2. MQTT 연결 상태, 수신된 MQTT 메시지 수, Kafka 전송 메시지 수를 기록합니다.
    3. 문제가 발생하면 경고 메시지를 출력하여, 빠르게 문제를 추적할 수 있게 합니다.
    4. 5분마다 카운터를 리셋하고, 정기적으로 시스템 상태를 확인합니다.

---

### 버전
java 17

### 어플리케이션 패키지 빌드 명령어
```
mvn clean package -DskipTests
```
### AWS 접속 명령어
```
// mobigen-key-pair.pem 위치에서 실행
ssh -i mobigen-key-pair.pem rocky@ec2-3-112-37-77.ap-northeast-1.compute.amazonaws.com
```
```
// bastion서버 -> master01서버로 이동
ssh -i .linkaidata-key.pem master01 
```
---


# MQTT 수집 어플리케이션 개발 가이드

## 1. 프로젝트 개요

MQTT 프로토콜 기반으로 토픽 데이터를 수집하고 가공하여 PostgreSQL에 저장하고, Kafka를 통해 데이터를 정제 후 전송하는 어플리케이션입니다.

### 주요 처리 프로세스

```
MQTT 브로커 데이터 수집
          ↓
수집 데이터 장비명에 맞게 장비 ID를 RDB 조회
          ↓
장비별 실행
          ↓
PSQL 데이터 insert
          ↓
데이터 정제 후 kafka produce (numeric 토픽)
```

## 2. 개발 환경

- Java 17 기반 exec JAR 형태로 개발
- 주요 설정 정보는 properties 파일로 관리
```
application.properties:
----
server.port=8081

mybatis.mapper-locations=classpath*:mappers/**/*.xml
mybatis.type-aliases-package=com.iris.partners.mqttcollector.model

mqtt.broker=tcp://baroness.iris.partners:31883
mqtt.topic=#
mqtt.username=baroness:baroness
mqtt.password=341fb6e6-05e6-11ef-90bb-1402ec06dcc4
mqtt.clientId=java-mqtt-client

# PostgreSQL 데이터베이스 연결 정보
spring.datasource.url=jdbc:postgresql://linkaidata-1118568624.ap-northeast-1.elb.amazonaws.com:32649/baroness
spring.datasource.username=baroness
spring.datasource.password=Baroness.07$
spring.datasource.driver-class-name=org.postgresql.Driver

onevision.kafka.bootstrap-servers=my-cluster-kafka-plain-bootstrap.kafka.svc.cluster.local:9092
onevision.kafka.topic=numeric

#onevision.resource.url=localhost:30155
onevision.resource.url=resource-service:80

# 로그 파일 경로 설정
logging.path=/home/rocky/mqttcollector/log
logging.level.root=INFO
logging.level.com.iris.partners.mqttcollector=DEBUG

# kafka
kafka.bootstrap-servers=my-cluster-kafka-plain-bootstrap.kafka.svc.cluster.local:9092
kafka.consume.group-id=MqttCollector
kafka.consume.topics.application-sync=application-sync

spring.kafka.bootstrap-servers=my-cluster-kafka-plain-bootstrap.kafka.svc.cluster.local:9092

```

## 3. 인프라 정보

### OneVision DCM

- 배포 환경: AWS Kubernetes 기반
- 주요 구성: Spark, Druid, Kafka, Elasticsearch 등

#### 접속 정보

| 서비스 | URL |
|--------|-----|
| Web | http://linkaidata-1118568624.ap-northeast-1.elb.amazonaws.com:30954 |
| Spark | http://linkaidata-1118568624.ap-northeast-1.elb.amazonaws.com:32080/ |
| Druid | http://linkaidata-1118568624.ap-northeast-1.elb.amazonaws.com:30088/unified-console.html# |
| Elasticsearch | http://linkaidata-1118568624.ap-northeast-1.elb.amazonaws.com:30920 |

- 계정: admin / ahqlwps.12#

### AWS 접속 정보

#### PostgreSQL

```bash
psql -h linkaidata-1118568624.ap-northeast-1.elb.amazonaws.com -p 32649 -U baroness -d baroness
# Password: Baroness.07$
```

#### Bastion 서버

```bash
ssh -i mobigen-key-pair.pem rocky@ec2-3-112-37-77.ap-northeast-1.compute.amazonaws.com
```

#### K8s 호스트 접근

```bash
ssh -i .linkaidata-key.pem master01
ssh -i .linkaidata-key.pem master02
ssh -i .linkaidata-key.pem master03
```

#### Kubernetes 명령어 (Master01)

```bash
sudo su -
kubectl get service -n onevision-dcm
```

### MQTT Broker 서버 정보

- 주소: baroness.iris.partners (14.35.255.226)
- 포트: 31883
- VHOST: baroness
- ID: baroness
- PW: 341fb6e6-05e6-11ef-90bb-1402ec06dcc4

### Baroness DB 정보

- PostgreSQL: 192.168.102.60:5432
- ID: baroness
- DB명: baroness
- Password: 341fb6e6-05e6-11ef-90bb-1402ec06dcc4

```bash
psql -h 192.168.102.60 -p 5432 -U baroness -d baroness
```

### MariaDB (OneVision)

- 연결 정보: jdbc:mariadb://mariadb.default.svc.cluster.local:3306/tcore_ui
- 계정: tcore / Tcore12#

## 4. 애플리케이션 배포 및 실행 프로세스

### 로컬 빌드

```bash
sudo JAVA_HOME="/Library/Java/JavaVirtualMachines/openjdk17.jdk/Contents/Home" mvn clean package -DskipTests
```

### 배포 단계

1. 완성된 어플리케이션 전송

   - 로컬에서 bastion 서버로 전송:
     ```bash
     scp -i /path/to/mobigen-key-pair.pem /path/to/mqttcollector-0.0.1.jar rocky@ec2-3-112-37-77.ap-northeast-1.compute.amazonaws.com:/home/rocky/
     ```

   - bastion에서 master01으로 전송:
     ```bash
     scp -i .linkaidata-key.pem /home/rocky/mqttcollector-0.0.1.jar master01:/home/rocky/mqttcollector
     ```

2. master01 서버 접근:
   ```bash
   ssh -i .linkaidata-key.pem master01
   ```

3. MQTT 어플리케이션 실행:
   ```bash
   /home/rocky/mqttcollector/restart.sh
   ```

   또는 직접 Java 실행:
   ```bash
   java -cp mqttcollector-0.0.1.jar com.iris.partners.mqttcollector.MqttCollectorApplication --spring.config.location=file:application.properties
   ```

## 5. 데이터 수집 검증 방법

### PostgreSQL 데이터 확인

```bash
psql -h linkaidata-1118568624.ap-northeast-1.elb.amazonaws.com -p 32649 -U baroness -d baroness
# Password: Baroness.07$

select * from bms_info;
select count(*) from bms_condition;
select * from bms_log;
```

### Kafka 데이터 확인

```bash
# root 계정으로 master01 접속
sudo su -
kubectl get svc -n kafka
kubectl exec -it my-cluster-kafka-0 -n kafka -- /bin/bash
/opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9094 --topic numeric --from-beginning
```

## 6. 카프카 데이터 포맷

### JSON 포맷 예시

```json
{
  "name": "플러그인명(필수)",
  "fields": {
    "메트릭명": "값",
    "메트릭명2": "값2"
  },
  "tags": {
    "tcore_id": "장비아이디",
    "collect_target": "디멘전"
  },
  "timestamp": "1714019600928"
}
```

### 필수 필드
- name: 플러그인명
- fields: 메트릭명 및 값
- tags: 장비 ID(tcore_id) 등
- timestamp: 타임스탬프

### 송신 데이터 예시

토픽: info/UGM170-serialNo/

```json
{
  "name": "UGM170_condition",
  "fields": {
    "lat": 37.123456789,
    "lon": 127.123456789
  },
  "tags": {
    "tcore_id": "1040477",
    "collect_target": "basic"
  },
  "timestamp": "1714019600928"
}
```

## 7. 로그 확인 방법

### MQTT 어플리케이션 로그

```bash
tail -100f log/mqtt-collector.log | grep "Message received"
```

### Baroness 로그 정보 (RabbitMQ)

```bash
ssh mobigen@vdap.iris.partners -p 20022
# Password: Mobigen.07$
sudo su -
kubectl exec -it -n baroness mq-collector-0 -- tail -F /app/logs/iot.log
kubectl exec -it -n baroness mq-collector-0 -- bash
```

### MQTT 메시지 직접 확인

테스트 스크립트 실행:
```bash
ssh mobigen@vdap.iris.partners -p 20022
# Password: Mobigen.07$
sudo su -
python test2.py
```

## 8. 데이터베이스 참조 정보

### OneVision MariaDB 테이블 정보

- 패키지명: tb_clt_pckage_bas
- 플러그인명: tb_clt_plugin_bas
- 메트릭명: tb_clt_colct_item_bas

### 데이터 분석 조건 예시

- 패키지명 / 플러그인명 / 메트릭명
  - basic / Load / load avg 15
  - iot / condition / data~~
  - iot / log / ~~
  - iot / info / ~~

## 9. 유용한 명령어 모음

### 파일 전송

```bash
# bastion에서 로컬로 파일 가져오기
scp -i /path/to/mobigen-key-pair.pem rocky@ec2-3-112-37-77.ap-northeast-1.compute.amazonaws.com:/home/rocky/file.txt /local/path/
```

### Kafka 관련

```bash
# Kafka 서비스 확인
kubectl get svc -n kafka

# Kafka pod 확인
kubectl get pods -n kafka

# Kafka 접속
kubectl exec -it my-cluster-kafka-2 -n kafka -- /bin/bash

# Kafka numeric topic 데이터 확인
/opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic numeric --from-beginning
```

### MariaDB 관련

```bash
# db 서비스 확인
kubectl get svc

# db pod 확인
kubectl get pod

# db 접속
kubectl exec -it mariadb -- /bin/bash
mysql -u tcore -p
# Password: Tcore12#
```

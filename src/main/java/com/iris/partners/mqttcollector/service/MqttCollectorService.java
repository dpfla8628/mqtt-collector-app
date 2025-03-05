package com.iris.partners.mqttcollector.service;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.HttpURLConnection;
import java.net.URL;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.sql.Timestamp;

import org.eclipse.paho.client.mqttv3.IMqttDeliveryToken;
import org.eclipse.paho.client.mqttv3.MqttCallback;
import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.json.JSONArray;
import org.json.JSONObject;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.iris.partners.mqttcollector.mapper.MqttCollectorMapper;
import com.iris.partners.mqttcollector.model.BmsCondition;
import com.iris.partners.mqttcollector.model.BmsInfo;
import com.iris.partners.mqttcollector.model.BmsLog;
import com.iris.partners.mqttcollector.model.ResourceData;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;

import org.springframework.kafka.annotation.KafkaListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import com.fasterxml.jackson.databind.ObjectMapper;

@Service
@EnableScheduling  // 스케줄링 기능을 활성화
public class MqttCollectorService {

    private Logger log = LoggerFactory.getLogger(this.getClass());

    @Autowired
    private MqttCollectorMapper mqttCollectorMapper;

    @Value("${mqtt.broker}")
    private String MQTT_BROKER;
    @Value("${mqtt.topic}")
    private String MQTT_TOPIC;
    @Value("${mqtt.username}")
    private String MQTT_USER;
    @Value("${mqtt.password}")
    private String MQTT_PASSWORD;
    @Value("${mqtt.clientId}")
    private String CLIENT_ID;

    @Value("${onevision.kafka.bootstrap-servers}")
    private String bootstrapServers;
    @Value("${onevision.kafka.topic}")
    private String topic;

    @Value("${onevision.resource.url}")
    private String resourceUrl;

    List<Map<String, String>> messageList = new ArrayList<>(); // 메시지 리스트

    // 스레드 안전한 리스트로 변경
    private List<JSONObject> resourceList = new CopyOnWriteArrayList<>(); // 장비 리스트

    private KafkaProducer<String, String> producer; // KafkaProducer를 재사용하기 위한 필드

    // Constructor with Kafka bootstrap servers
    public MqttCollectorService() {
        // Register Shutdown Hook
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            log.info("Shutdown hook triggered. Closing KafkaProducer...");
            closeProducer();
        }));
    }
    /**
     * Consume.
     *
     * @param message the message
     */
    @KafkaListener(topics = {"${kafka.consume.topics.application-sync}"},
        groupId = "${kafka.consume.group-id}", 
        concurrency = "1" // 병렬 처리 제한
    )
    public void consume(ConsumerRecord<?, Map<String, String>> message) {
        try {
            log.info("Resource list has been updated");
            ResourceData resourceData = (ResourceData) new ObjectMapper().readValue(String.valueOf(message.value()), ResourceData.class);
            JSONObject newResource = new JSONObject();
            if ("CREATE".equalsIgnoreCase(resourceData.getType().toString())) {
                // 필요한 필드만 추출하여 새로운 JSON 객체 생성
                newResource.put("resourceId", resourceData.getResourceId());
                newResource.put("resourceName", resourceData.getMessage().getResourceName());
                resourceList.add(newResource);
            } else if ("DELETE".equalsIgnoreCase(resourceData.getType().toString())) {
                // DELETE 이벤트 처리: resourceId가 일치하는 항목 제거
                resourceList.removeIf(resource -> {
                    return resource.get("resourceId").toString().trim().equals(resourceData.getResourceId().toString().trim());
                });
            }
        } catch (Exception e) {
            log.error("Error consuming Kafka message", e);
        }
    }
    @Scheduled(fixedRate = 300)  // 0.3초마다 실행
    private void processBulkInsert() {
        if (!messageList.isEmpty() && !resourceList.isEmpty()) {
            // 배열에 쌓인 데이터를 Bulk Insert
            log.info("Bulk Insert Start");
                
            Integer count = 0;
            
            Map<String, JSONObject> resourceMap = resourceList.stream()
                .collect(Collectors.toMap(resource -> resource.getString("resourceName"), resource -> resource));

            for (Map<String, String> messageMap : messageList) {
                String topic = messageMap.get("topic");
                String resourceName = extractResourceNameWithRegex(topic);
                String tcore_id = null;
                
                JSONObject resource = resourceMap.get(resourceName);
                if (resource != null) {
                    tcore_id = Integer.toString(resource.getInt("resourceId"));
                    messageMap.put("tcore_id", tcore_id);
                    count++;
                }
            }
            
            // 후속 데이터 처리 및 Bulk Insert
            if (count > 0) {
                List<BmsCondition> conditionList = new ArrayList<>();
                List<BmsLog> logList = new ArrayList<>();
                List<BmsInfo> infoList = new ArrayList<>();
                String name = null;
                
                for (Map<String, String> messageMap : messageList) {
                    String messagePayload = messageMap.get("message");  // "message" 키에 해당하는 값 추출
                    String topic = messageMap.get("topic");  // "topic" 키에 해당하는 값 추출
                    String tcore_id = messageMap.get("tcore_id");  // "tcore_id" 키에 해당하는 값 추출
                    // 2. 각 토픽에 맞게 데이터 처리 및 PGSQL Insert
                    if (topic.contains("condition/")) {
                        name = "condition";
                        BmsCondition bmsCondition = processConditionMessage(messagePayload, tcore_id);
                        if (bmsCondition != null && bmsCondition.getTcoreId() != null && !bmsCondition.getTcoreId().isEmpty()) {
                            conditionList.add(bmsCondition);
                        }
                    } else if (topic.contains("log/")) {
                        name = "log";
                        BmsLog bmsLog = processLogMessage(messagePayload, tcore_id);
                        if (bmsLog != null && bmsLog.getTcoreId() != null && !bmsLog.getTcoreId().isEmpty()) {
                            logList.add(bmsLog);
                        }
                    } else if (topic.contains("info/")) {
                        name = "info";
                        BmsInfo bmsinfo = processInfoMessage(messagePayload, tcore_id);
                        if (bmsinfo != null && bmsinfo.getTcoreId() != null && !bmsinfo.getTcoreId().isEmpty()) {
                            infoList.add(bmsinfo);
                        }
                    }
                }
                // condition Bulk Insert를 위해 리스트 전달
                if (!conditionList.isEmpty()) {
                    mqttCollectorMapper.insertBmsCondition(conditionList);
                    log.info("Condition Bulk Insert completed.");
                }
                // log Bulk Insert를 위해 리스트 전달
                if (!logList.isEmpty()) {
                    mqttCollectorMapper.insertBmsLog(logList);
                    log.info("Log Bulk Insert completed.");
                }
                // info Bulk Insert를 위해 리스트 전달
                if (!infoList.isEmpty()) {
                    mqttCollectorMapper.insertBmsInfo(infoList);
                    log.info("Info Bulk Insert completed.");
                }
                for (Map<String, String> messageMap : messageList) {
                    String messagePayload = messageMap.get("message");  // "message" 키에 해당하는 값 추출
                    String tcore_id = messageMap.get("tcore_id");  // "tcore_id" 키에 해당하는 값 추출
                    // 3. kafka 전송
                    mqttKafkaProducer(messagePayload, tcore_id, name);
                }
                // 데이터 처리 후 리스트 비우기
                messageList.clear();
            } else {
                log.debug("No Matching Resource Found");
            }
            messageList.clear();
        }
    }

    public void monitoring() {
        try {
            // 1. 전체 장비 정보 조회
            // linkaidata-master01
            resourceList = getAllResourceList();

            // MQTT 클라이언트 생성
            MqttClient client = new MqttClient(MQTT_BROKER, CLIENT_ID);

            // 연결 옵션 설정
            MqttConnectOptions options = new MqttConnectOptions();
            options.setUserName(MQTT_USER);
            options.setPassword(MQTT_PASSWORD.toCharArray());
            options.setCleanSession(false); // 지속 세션 사용

            // 타임아웃 및 유지 옵션 추가
            options.setKeepAliveInterval(120); // 120초마다 ping 전송
            options.setAutomaticReconnect(true); // 자동 재연결 설정
            options.setConnectionTimeout(60); // 연결 타임아웃을 60초로 설정

            // 콜백 함수 설정
            MqttCallback callback = new MqttCallback() {
                @Override
                public void connectionLost(Throwable cause) {
                    log.warn("Connection lost: {}", cause.getMessage());
                }

                // mqtt 메시지 수신
                @Override
                public void messageArrived(String topic, MqttMessage message) {
                    String messagePayload = new String(message.getPayload());
                    log.debug("Message received - Topic: {}, Message: {}", topic, messagePayload);

                    // 메시지를 1초 단위로 List에 저장
                    Map<String, String> messageData = new HashMap<>();
                    messageData.put("topic", topic);
                    messageData.put("message", messagePayload);
                    messageList.add(messageData);
                }

                @Override
                public void deliveryComplete(IMqttDeliveryToken token) {
                    try {
                        log.info("Delivery complete for message ID: {}", token.getMessageId());
                    } catch (Exception e) {
                        log.error("Error retrieving message ID", e);
                    }
                }
            };

            client.setCallback(callback);

            // 브로커 연결
            client.connect(options);
            if (client.isConnected()) {
                log.info("Successfully connected to broker.");
            } else {
                log.warn("Failed to connect to broker.");
            }

            // 모든 토픽 구독
            log.info("Subscribing to topic: {}", MQTT_TOPIC);
            client.subscribe(MQTT_TOPIC);


            // test
            // String testTopic = "condition/UGM170-10002/";
            // String testMessagePayload = "{\n" +
            // "    \"datatime\":\"24/12/11_14:48:34.832\",\n" +
            // "    \"timezone\":9.00,\n" +
            // "    \"lat\":35.472452223,\n" +
            // "    \"lon\":140.255159155,\n" +
            // "    \"op_mode\":3,\n" +
            // "    \"sys_mode\":2,\n" +
            // "    \"uni_posi\":2,\n" +
            // "    \"fuel_lv\":54,\n" +
            // "    \"sog\":4.8,\n" +
            // "    \"pb_data\":\"T1TES2\",\n" +
            // "    \"pb_prg\":72.2,\n" +
            // "    \"pb_est\":1,\n" +
            // "    \"alert_m\":null\n" +
            // "}";
    
        
            // MqttMessage testMessage = new MqttMessage(testMessagePayload.getBytes());
        
            // // messageArrived를 강제로 호출
            // log.info("Simulating message arrival for testing...");
            // try {
            //     callback.messageArrived(testTopic, testMessage);
            // } catch (Exception e) {
            //     e.printStackTrace();
            // }


        } catch (MqttException e) {
            log.error("Error connecting to MQTT broker", e);
        }
    }
    public static String extractResourceNameWithRegex(String topic) {
        Pattern pattern = Pattern.compile("^[^/]+/([^/]+)/"); // 첫 "/" 뒤의 값을 추출
        Matcher matcher = pattern.matcher(topic);
        
        if (matcher.find()) {
            return matcher.group(1);
        }
        
        return null; // 패턴에 맞지 않으면 null 반환
    }
    private List<JSONObject> getAllResourceList() {
        // 호출할 API URL
        String apiUrl = "http://"+resourceUrl+"/resource/v1/resources";

        try {
            // URL 객체 생성
            URL url = new URL(apiUrl);

            // HttpURLConnection 객체 생성
            HttpURLConnection connection = (HttpURLConnection) url.openConnection();

            // GET 요청 설정
            connection.setRequestMethod("GET");
            connection.setRequestProperty("Accept", "application/json");

            // 응답 코드 확인
            int responseCode = connection.getResponseCode();

            // 응답이 정상일 경우
            if (responseCode == HttpURLConnection.HTTP_OK) {
                // 응답 읽기
                BufferedReader in = new BufferedReader(new InputStreamReader(connection.getInputStream()));
                String inputLine;
                StringBuilder response = new StringBuilder();
                
                while ((inputLine = in.readLine()) != null) {
                    response.append(inputLine);
                }
                in.close();

                // JSON 파싱
                String jsonResponse = response.toString();
                JSONArray jsonArray = new JSONArray(jsonResponse);

                // 필요한 데이터만 추출하여 새로운 배열 생성
                return extractResourceData(jsonArray);
            } else {
                log.warn("GET request failed. Response Code: {}", responseCode);
            }
        } catch (Exception e) {
            log.error("Error fetching resource list", e);
        }
        return null;
    }

    // resourceId와 resourceName만 추출하여 새로운 배열 생성
    public static List<JSONObject> extractResourceData(JSONArray jsonArray) {
        List<JSONObject> resourceList = new ArrayList<>();

        // JSON 배열을 순회하며 필요한 데이터만 추출
        for (int i = 0; i < jsonArray.length(); i++) {
            JSONObject resource = jsonArray.getJSONObject(i);
            JSONObject newResource = new JSONObject();

            // 필요한 필드만 추출하여 새로운 JSON 객체 생성
            newResource.put("resourceId", resource.getInt("resourceId"));
            newResource.put("resourceName", resource.getString("resourceName"));

            // 결과 리스트에 추가
            resourceList.add(newResource);
        }
        return resourceList;
    }
    // Condition MQTT 메시지를 DB에 저장하는 메소드
    private BmsCondition processConditionMessage(String message, String tcore_id) {
        try {
            // JSON 파싱
            ObjectMapper objectMapper = new ObjectMapper();
            JsonNode jsonNode = objectMapper.readTree(message);
    
            // 각 필드 추출 및 null 체크
            BmsCondition bmsCondition = new BmsCondition();
            bmsCondition.setTcoreId(tcore_id);
            bmsCondition.setCollectDatetime(new Timestamp(System.currentTimeMillis()));
            bmsCondition.setLat(jsonNode.has("lat") ? jsonNode.get("lat").asDouble(0.0) : null); // 0.0은 기본값
            bmsCondition.setLon(jsonNode.has("lon") ? jsonNode.get("lon").asDouble(0.0) : null);
            bmsCondition.setOpMode(jsonNode.has("op_mode") ? jsonNode.get("op_mode").asInt(0) : null); // 0은 기본값
            bmsCondition.setSysMode(jsonNode.has("sys_mode") ? jsonNode.get("sys_mode").asInt(0) : null);
            bmsCondition.setUniPosi(jsonNode.has("uni_posi") ? jsonNode.get("uni_posi").asInt(0) : null);
            bmsCondition.setFuelLv(jsonNode.has("fuel_lv") ? jsonNode.get("fuel_lv").asInt(0) : null);
            bmsCondition.setSog(jsonNode.has("sog") ? jsonNode.get("sog").asDouble(0.0) : null);
            bmsCondition.setPbData(jsonNode.has("pb_data") ? jsonNode.get("pb_data").asText(null) : null);
            bmsCondition.setPbPrg(jsonNode.has("pb_prg") ? jsonNode.get("pb_prg").asDouble(0.0) : null);
            bmsCondition.setPbEst(jsonNode.has("pb_est") ? jsonNode.get("pb_est").asInt(0) : null);
            bmsCondition.setAlertM(jsonNode.has("alert_m") ? jsonNode.get("alert_m").asText(null) : null);
            bmsCondition.setVehicleId(jsonNode.has("vehicleId") ? jsonNode.get("vehicleId").asText(null) : null);
    
            return bmsCondition;
        } catch (Exception e) {
            log.error("Error parsing message: " + e.getMessage());
        }
        return null;
    }
    // Info MQTT 메시지를 DB에 저장하는 메소드
    private BmsInfo processInfoMessage(String message, String tcore_id) {
        try {
            // JSON 파싱
            ObjectMapper objectMapper = new ObjectMapper();
            JsonNode jsonNode = objectMapper.readTree(message);

            // BmsInfo 객체 생성
            BmsInfo bmsInfo = new BmsInfo();
            bmsInfo.setTcoreId(tcore_id);
            bmsInfo.setSwVer1(jsonNode.has("sw_ver1") ? jsonNode.get("sw_ver1").asText() : null);
            bmsInfo.setSwVer2(jsonNode.has("sw_ver2") ? jsonNode.get("sw_ver2").asText() : null);
            bmsInfo.setSwVer3(jsonNode.has("sw_ver3") ? jsonNode.get("sw_ver3").asText() : null);
            bmsInfo.setCollectDatetime(new Timestamp(System.currentTimeMillis()));
            bmsInfo.setVehicleId(jsonNode.has("vehicle_id") ? jsonNode.get("vehicle_id").asText() : null);

            return bmsInfo;
        } catch (Exception e) {
            log.error("Error parsing info message: " + e.getMessage());
        }
        return null;
    }
    // Log MQTT 메시지를 DB에 저장하는 메소드
    private BmsLog processLogMessage(String message, String tcore_id) {
        try {
            // JSON 파싱
            ObjectMapper objectMapper = new ObjectMapper();
            JsonNode jsonNode = objectMapper.readTree(message);

            // BmsLog 객체 생성
            BmsLog bmsLog = new BmsLog();
            bmsLog.setTcoreId(tcore_id);
            bmsLog.setCollectDatetime(new Timestamp(System.currentTimeMillis()));
            bmsLog.setErrCode(jsonNode.has("err_code") ? jsonNode.get("err_code").asInt() : null);
            bmsLog.setEgTime(jsonNode.has("eg_time") ? jsonNode.get("eg_time").floatValue() : null);
            bmsLog.setEgRpm(jsonNode.has("eg_rpm") ? jsonNode.get("eg_rpm").asInt() : null);
            bmsLog.setRoll(jsonNode.has("roll") ? jsonNode.get("roll").floatValue() : null);
            bmsLog.setPitch(jsonNode.has("pitch") ? jsonNode.get("pitch").floatValue() : null);
            bmsLog.setFuelCons(jsonNode.has("fuel_cons") ? jsonNode.get("fuel_cons").floatValue() : null);
            bmsLog.setOsideTemp(jsonNode.has("oside_temp") ? jsonNode.get("oside_temp").floatValue() : null);
            bmsLog.setSlamPre(jsonNode.has("slam_pre") ? jsonNode.get("slam_pre").floatValue() : null);
            bmsLog.setQuality(jsonNode.has("quality") ? jsonNode.get("quality").asInt() : null);
            bmsLog.setHeadType(jsonNode.has("head_type") ? jsonNode.get("head_type").asInt() : null);
            bmsLog.setNumSv(jsonNode.has("num_sv") ? jsonNode.get("num_sv").asInt() : null);
            bmsLog.setAge(jsonNode.has("age") ? jsonNode.get("age").floatValue() : null);
            bmsLog.setHdop(jsonNode.has("hdop") ? jsonNode.get("hdop").floatValue() : null);
            bmsLog.setBtVolt(jsonNode.has("bt_volt") ? jsonNode.get("bt_volt").floatValue() : null);
            bmsLog.setEgWtemp(jsonNode.has("eg_wtemp") ? jsonNode.get("eg_wtemp").asInt() : null);
            bmsLog.setMowTime(jsonNode.has("mow_time") ? jsonNode.get("mow_time").floatValue() : null);
            bmsLog.setSterIns(jsonNode.has("ster_ins") ? jsonNode.get("ster_ins").asInt() : null);
            bmsLog.setSterFb(jsonNode.has("ster_fb") ? jsonNode.get("ster_fb").asInt() : null);
            bmsLog.setTrvIns(jsonNode.has("trv_ins") ? jsonNode.get("trv_ins").asInt() : null);
            bmsLog.setTrvFb(jsonNode.has("trv_fb") ? jsonNode.get("trv_fb").asInt() : null);

            // Optional fields for ULM model
            bmsLog.setWkArea(jsonNode.has("wk_area") ? jsonNode.get("wk_area").doubleValue() : null);
            bmsLog.setReelMt(jsonNode.has("reel_mt") ? jsonNode.get("reel_mt").floatValue() : null);
            bmsLog.setSootPerc(jsonNode.has("soot_perc") ? jsonNode.get("soot_perc").asInt() : null);
            bmsLog.setEgHyd(jsonNode.has("eg_hyd") ? jsonNode.get("eg_hyd").floatValue() : null);
            bmsLog.setEgDmtorq(jsonNode.has("eg_dmtorq") ? jsonNode.get("eg_dmtorq").asInt() : null);
            bmsLog.setEgTorq(jsonNode.has("eg_torq") ? jsonNode.get("eg_torq").asInt() : null);
            bmsLog.setEgLfac(jsonNode.has("eg_lfac") ? jsonNode.get("eg_lfac").asInt() : null);
            bmsLog.setEgAcel1(jsonNode.has("eg_acel1") ? jsonNode.get("eg_acel1").asInt() : null);
            bmsLog.setEgDmrpm(jsonNode.has("eg_dmrpm") ? jsonNode.get("eg_dmrpm").asInt() : null);
            bmsLog.setEgFuelcons(jsonNode.has("eg_fuelcons") ? jsonNode.get("eg_fuelcons").floatValue() : null);
            bmsLog.setEgThtop(jsonNode.has("eg_thtop") ? jsonNode.get("eg_thtop").floatValue() : null);
            bmsLog.setEgBoost(jsonNode.has("eg_boost") ? jsonNode.get("eg_boost").asInt() : null);
            bmsLog.setInmTemp(jsonNode.has("inm_temp") ? jsonNode.get("inm_temp").asInt() : null);
            bmsLog.setAtmsPress(jsonNode.has("atms_press") ? jsonNode.get("atms_press").asInt() : null);
            bmsLog.setInairTemp(jsonNode.has("inair_temp") ? jsonNode.get("inair_temp").asInt() : null);
            bmsLog.setRailPress(jsonNode.has("rail_press") ? jsonNode.get("rail_press").asInt() : null);
            bmsLog.setInairVol(jsonNode.has("inair_vol") ? jsonNode.get("inair_vol").floatValue() : null);
            bmsLog.setDocTemp(jsonNode.has("doc_temp") ? jsonNode.get("doc_temp").floatValue() : null);
            bmsLog.setDpfTemp1(jsonNode.has("dpf_temp1") ? jsonNode.get("dpf_temp1").floatValue() : null);
            bmsLog.setDpfDifp(jsonNode.has("dpf_difp") ? jsonNode.get("dpf_difp").floatValue() : null);
            bmsLog.setDpfTemp2(jsonNode.has("dpf_temp2") ? jsonNode.get("dpf_temp2").floatValue() : null);
            bmsLog.setDpfLv(jsonNode.has("dpf_lv") ? jsonNode.get("dpf_lv").asInt() : null);
            bmsLog.setDpfSt(jsonNode.has("dpf_st") ? jsonNode.get("dpf_st").asText() : null);
            bmsLog.setRegSt(jsonNode.has("reg_st") ? jsonNode.get("reg_st").asText() : null);
            bmsLog.setRegSw(jsonNode.has("reg_sw") ? jsonNode.get("reg_sw").asText() : null);

            bmsLog.setVehicleId(jsonNode.has("vehicle_id") ? jsonNode.get("vehicle_id").asText() : null);

            return bmsLog;
        } catch (Exception e) {
            log.error("Error parsing log message: " + e.getMessage());
        }
        return null;
    }
    // 메시지 처리 및 Kafka 전송
    public void mqttKafkaProducer(String messagePayload, String tcore_id, String name) {
        try {
            // JSON 파싱
            ObjectMapper objectMapper = new ObjectMapper();
            JsonNode jsonNode = objectMapper.readTree(messagePayload);

            // Kafka 전송 데이터 구성
            Map<String, Object> kafkaData = new HashMap<>();

            // 필수 필드: name
            kafkaData.put("name", name);

            // fields 구성
            Map<String, Object> fields = new HashMap<>();
            jsonNode.fieldNames().forEachRemaining(field -> {
                fields.put(field, jsonNode.get(field).asText()); // 모든 데이터를 fields로 추가
            });
            kafkaData.put("fields", fields);

            // tags 구성
            Map<String, String> tags = new HashMap<>();
            tags.put("tcore_id", tcore_id); // 장비 ID
            kafkaData.put("tags", tags);

            // timestamp 구성
            kafkaData.put("timestamp", System.currentTimeMillis()); // 현재 타임스탬프

            // JSON 직렬화
            String kafkaMessage = objectMapper.writeValueAsString(kafkaData);


            // Kafka로 메시지 전송
            KafkaProducer<String, String> kafkaProducer = getOrCreateKafkaProducer();
            ProducerRecord<String, String> record = new ProducerRecord<>(topic, kafkaMessage);
            kafkaProducer.send(record, (metadata, exception) -> {
                if (exception != null) {
                    log.error("Error sending data to Kafka: {}", exception.getMessage(), exception);
                } else {
                    log.info("Data sent to Kafka successfully: {}", kafkaMessage);
                }
            });
        } catch (Exception e) {
            log.error("Error processing log message: {}", e.getMessage(), e);
        }
    }

    // KafkaProducer 생성 또는 기존 프로듀서 반환
    private synchronized KafkaProducer<String, String> getOrCreateKafkaProducer() {
        if (producer == null) {
            Properties props = new Properties();
            props.put("bootstrap.servers", bootstrapServers); // application.properties에서 로드한 값 사용
            props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
            props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");
            producer = new KafkaProducer<>(props);
            log.info("KafkaProducer created successfully");
        }
        return producer;
    }
    // 애플리케이션 종료 시 프로듀서 닫기
    public void closeProducer() {
        if (producer != null) {
            producer.close();
            log.info("KafkaProducer closed successfully");
            producer = null; // 재생성 가능하도록 null로 설정
        }
    }
}
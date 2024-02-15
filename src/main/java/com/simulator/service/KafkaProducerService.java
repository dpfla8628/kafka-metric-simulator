package com.simulator.service;

import java.io.File;
import java.io.FileReader;
import java.io.IOException;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import javax.annotation.PostConstruct;

import org.json.simple.JSONObject;
import org.json.simple.parser.JSONParser;
import org.json.simple.parser.ParseException;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.util.concurrent.ListenableFuture;
import org.springframework.util.concurrent.ListenableFutureCallback;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Slf4j
@RequiredArgsConstructor
@Service
public class KafkaProducerService {

    @Value("${topic}")
    private String topic; // Kafka 토픽 이름.

    @Value("${tcore_id}")
    private String tcoreId; // 메시지에 사용될 tcore_id 목록.

    @Value("${scheduled_cron}")
    private int scheduledCron; // 메시지를 전송할 주기.

    @Value("${detail_scheduled_cron}")
    private int detailScheduledCron; // tcore_id별로 메시지 전송 시 딜레이를 주기 위한 설정.

    @Value("${file_path}")
    private String filePath; // JSON 파일이 위치한 디렉토리 경로.

    // Optional
    @Value("${datetime_duration:null}")
    private String datetimeDuration; // 메시지 생성을 시작할 시간과 종료할 시간.

    // Optional
    @Value("${execution_duration:-1}")
    private int executionDuration; // 서비스 실행 시간(초단위).

    // Optional
    @Value("${app_send_msg_count:-1}")
    private int messageCount; // 전송할 메시지의 최대 개수.

    LocalDateTime startTime = null; // 메시지 생성을 시작할 시간.
    LocalDateTime endTime = null; // 메시지 생성을 종료할 시간.

    private final KafkaTemplate<String, String> kafkaTemplate; // Kafka 메시지를 보내기 위한 KafkaTemplate 객체.
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(); // 스케줄러 서비스.

    @PostConstruct // 초기화 메서드. 객체 생성 후 자동으로 실행됨.
    public void init() {
        logConfiguration(); // 로그 출력
        validateConfiguration(); // 유효성 체크
        parseDatetimeDuration(); // 시작, 종료 시간 파싱
        scheduleShutdown(); // 스케쥴링 종료 설정
    }

    private void logConfiguration() {
        log.info("Initializing KafkaProducerService with the following configuration: " +
                "topic={}, tcoreId={}, filePath={}, executionDuration={}, scheduledCron={}, " +
                "detailScheduledCron={}, datetimeDuration={}, messageCount={}",
                topic, tcoreId, filePath, executionDuration, scheduledCron,
                detailScheduledCron, datetimeDuration, messageCount);
    }

    private void validateConfiguration() {
        // 필수 설정 값이 비어 있거나 null인지 검사
        if (topic == null || topic.trim().isEmpty()) {
            throw new IllegalArgumentException("topic configuration must not be null or empty");
        }
        if (tcoreId == null || tcoreId.trim().isEmpty()) {
            throw new IllegalArgumentException("tcore_id configuration must not be null or empty");
        }
        if (filePath == null || filePath.trim().isEmpty()) {
            throw new IllegalArgumentException("file_path configuration must not be null or empty");
        }
        if (scheduledCron < 0) {
            throw new IllegalArgumentException("scheduled_cron must be a positive integer");
        }
        if (detailScheduledCron < 0) {
            throw new IllegalArgumentException("detail_scheduled_cron must be a positive integer");
        }

        // datetimeDuration 형식 검증
        if (!datetimeDuration.equals("null") && datetimeDuration != null && !datetimeDuration.trim().isEmpty()) {
            try {
                String[] timeRange = datetimeDuration.split(",");
                LocalDateTime.parse(timeRange[0], DateTimeFormatter.ISO_LOCAL_DATE_TIME);
                LocalDateTime.parse(timeRange[1], DateTimeFormatter.ISO_LOCAL_DATE_TIME);
            } catch (DateTimeParseException | ArrayIndexOutOfBoundsException e) {
                throw new IllegalArgumentException(
                        "The 'datetime_duration' format is invalid. Expected format: yyyy-MM-ddTHH:mm:ss,yyyy-MM-ddTHH:mm:ss.");
            }
        }

        log.info("All configuration parameters are valid.");
    }

    private void parseDatetimeDuration() {
        if (!datetimeDuration.equals("null") && datetimeDuration != null && !datetimeDuration.trim().isEmpty()) {
            String[] timeRange = datetimeDuration.split(",");

            startTime = LocalDateTime.parse(timeRange[0], DateTimeFormatter.ISO_LOCAL_DATE_TIME);
            endTime = LocalDateTime.parse(timeRange[1], DateTimeFormatter.ISO_LOCAL_DATE_TIME);
        } else {
            startTime = LocalDateTime.now();
            endTime = LocalDateTime.MAX;
        }
    }

    private void scheduleShutdown() {
        if (executionDuration > 0) {
            // executionDuration이 초 단위로 설정되어 있다고 가정하고, 밀리초 단위로 변환
            long delay = TimeUnit.SECONDS.toMillis(executionDuration);
            scheduler.schedule(this::shutdownApplication, delay, TimeUnit.MILLISECONDS);
        } else {
            log.info("No shutdown scheduled due to infinite execution duration.");
        }
    }

    public void shutdownApplication() {
        long delay = TimeUnit.SECONDS.toMillis(executionDuration);

        log.info("Shutdown delay expired, terminating application! (execution_duration_seconds: {})",
                delay);
        System.exit(0);
    }

    @Scheduled(initialDelay = 0, fixedDelayString = "${scheduled_cron}") // 메서드를 주기적으로 실행하는 스케줄 설정.
    public void produceMessage() {
        // 시간 계산
        long timestamp = calculateCurrentTimestamp();

        // 종료 조건 검사 및 필요시 애플리케이션 종료
        checkAndTerminateIfNecessary(timestamp);

        // tcore_id를 콤마로 분리하여 리스트에 추가.
        List<String> tcoreIdList = parseTcoreIds(tcoreId);

        // 설정된 디렉토리에서 JSON 파일을 읽음.
        List<JSONObject> jsonList = readJsonFiles(filePath);

        log.info("Produce Message - BEGIN");

        // tcoreId 별 루프
        int count = 0;
        for (String tcoreId : tcoreIdList) {
            try {
                Thread.sleep(detailScheduledCron);
                for (JSONObject json : jsonList) {
                    // JSON 객체 업데이트 로직을 여기에 구현
                    JSONObject updatedJson = updateJsonAttributes(json, tcoreId, timestamp);

                    // 업데이트된 JSON 객체를 sendKafkaMessage 메서드에 전달
                    sendKafkaMessage(topic, updatedJson);

                    if (messageCount > -1 && ++count >= messageCount) {
                        log.info(
                                "Maximum number of messages sent has been exceeded, terminating application! (app_send_msg_count: {})",
                                messageCount);
                        System.exit(0);
                    }
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                log.error("Thread interrupted", e);
            }
        }

        log.info("Produce Message - END");
    }

    private long calculateCurrentTimestamp() {
        LocalDateTime currentDatetime;
        if (!"null".equals(datetimeDuration)) {
            String[] timeRange = datetimeDuration.split(",");
            LocalDateTime startTime = LocalDateTime.parse(timeRange[0], DateTimeFormatter.ISO_LOCAL_DATE_TIME);
            currentDatetime = startTime.plus(scheduledCron, ChronoUnit.MILLIS);
        } else {
            currentDatetime = LocalDateTime.now();
        }

        return currentDatetime.atZone(ZoneId.systemDefault()).toInstant().toEpochMilli();
    }

    private void checkAndTerminateIfNecessary(long currentTimestamp) {
        long endTimeMillis;
        // endTime이 LocalDateTime.MAX와 같은지 확인
        if (endTime.equals(LocalDateTime.MAX)) {
            endTimeMillis = Long.MAX_VALUE;
        } else {
            endTimeMillis = endTime.atZone(ZoneId.systemDefault()).toInstant().toEpochMilli();
        }

        // 현재 시간이 설정된 종료 시간을 초과했는지 확인
        if (currentTimestamp > endTimeMillis) {
            log.info("Datetime duration expired, terminating application!");
            System.exit(0);
        }
    }

    private List<String> parseTcoreIds(String tcoreIds) {
        return Arrays.asList(tcoreIds.split(","));
    }

    private List<JSONObject> readJsonFiles(String filePath) {
        List<JSONObject> jsonList = new ArrayList<>();
        File dir = new File(filePath);
        File[] files = dir.listFiles();

        JSONParser parser = new JSONParser();
        for (File file : files) {
            try (FileReader reader = new FileReader(file)) {
                Object obj = parser.parse(reader);
                if (obj instanceof JSONObject) {
                    jsonList.add((JSONObject) obj);
                }
            } catch (IOException | ParseException e) {
                log.error("Error reading JSON file: {}", file.getPath(), e);
            }
        }
        return jsonList;
    }

    private void sendKafkaMessage(String topic, JSONObject updatedJson) {
        String message = updatedJson.toJSONString();
        ListenableFuture<SendResult<String, String>> future = kafkaTemplate.send(topic, message);
        addCallbackToFuture(future);
    }

    private JSONObject updateJsonAttributes(JSONObject json, String tcoreId, long timestamp) {
        JSONObject updatedJson = new JSONObject(json);
        // "tags" 객체 내 "tcore_id"와 "timestamp" 업데이트
        JSONObject tags = (JSONObject) updatedJson.getOrDefault("tags", new JSONObject());
        tags.put("tcore_id", tcoreId);
        updatedJson.put("tags", tags);
        updatedJson.put("timestamp", timestamp);

        return updatedJson;
    }

    private void addCallbackToFuture(ListenableFuture<?> future) {
        future.addCallback(new ListenableFutureCallback<Object>() {
            @Override
            public void onFailure(Throwable ex) {
                log.error("ERROR Kafka error happened", ex);
            }

            @Override
            public void onSuccess(Object result) {
                log.info("SUCCESS!! This is the result: {}", result);
            }
        });
    }

}

# Test Kafka Metric Simulator

이 프로젝트는 파일 시스템에 저장된 JSON 메트릭 샘플을 읽어 Kafka 토픽으로 주기적으로 전송하는 **Spring Boot 기반 배치형 시뮬레이터**입니다. 개발 관점에서 보면, 스케줄링과 시간 구간 제어, 전송 건수 제한을 조합해 재현 가능한 메트릭 스트림을 만드는 데 목적이 있습니다.

## 주요 동작
- 애플리케이션 시작 시 설정 값을 검증합니다.
- `scheduled_cron` 주기마다 전송 루프를 실행합니다.
- `tcore_id` 목록을 순회하며 각 ID에 대해 JSON 파일 목록을 읽고, 각 JSON에 `tags.tcore_id`와 `timestamp`를 갱신해 Kafka로 전송합니다.
- 필요 시 실행 시간(`execution_duration`), 전송 건수(`app_send_msg_count`), 기간(`datetime_duration`) 조건을 만족하면 프로세스를 종료합니다.

## 구성 요소
- `SpringbootKafkaProducerApplication`: Spring Boot 엔트리포인트, **웹 서버 없이** 실행됩니다.
- `KafkaTemplateConfiguration`: Kafka Producer 설정을 구성하고 `KafkaTemplate`을 제공합니다.
- `KafkaProducerService`: 스케줄링, JSON 읽기, 메시지 변환, Kafka 전송을 담당합니다.

## 설정 (application.yml)
`src/main/resources/application.yml`을 수정합니다.

```yaml
spring:
  output:
    ansi:
      enabled: always

bootstrap-servers: 192.168.101.241:9092

topic: numeric

tcore_id: 1037535,1037536,1037537,1037538,1037539,1037540,1037541,1037542,1037543,1037544

scheduled_cron: 30000 # 30초 주기

detail_scheduled_cron: 3000 # tcore_id 간 대기 (ms)

file_path: C:/Users/mobigen/Documents/예제메트릭

# Optional
# execution_duration: 60000 # 실행 시간 (초)
# app_send_msg_count: 1000 # 총 전송 건수 제한
# datetime_duration: 2023-05-31T10:00:00,2023-05-31T10:02:00 # 전송 기간
```

## 데이터 형식 기대값
- 입력 파일은 디렉토리(`file_path`)에 있는 JSON 파일들입니다.
- 각 JSON은 `tags` 객체를 포함하고 있다고 가정합니다.
- 전송 직전 다음 값이 갱신됩니다: `tags.tcore_id`(현재 순회 중인 ID), `timestamp`(현재 시각, epoch millis).

## 실행
Gradle 또는 실행 스크립트 환경에 맞게 구동합니다.

```bash
./gradlew bootRun
```

## 종료 조건
- `execution_duration`이 설정되면 해당 시간이 지나면 종료합니다.
- `app_send_msg_count`가 설정되면 해당 건수 이상 전송 시 종료합니다.
- `datetime_duration`이 설정되면 종료 시각 이후에는 종료합니다.

## 개발자 메모
- 스케줄은 `fixedDelay` 기반이며, 내부에서 `Thread.sleep(detail_scheduled_cron)`로 ID 간 지연을 둡니다.
- JSON 파일은 매 스케줄마다 다시 읽히므로 파일 변경 내용을 즉시 반영할 수 있습니다.
- Kafka 전송은 비동기이며, 성공/실패 콜백이 로그로 기록됩니다.

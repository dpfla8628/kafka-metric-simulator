# configuration

## application.yml
```
spring:
  output:
    ansi:
      enabled: always

# logging level을 info로 설정 시 레코드 생성때 마다 출력
logging:
  level:
    root: WARN

# 카프카 브로커 서버 정보 입력
bootstrap-servers: 192.168.101.241:9092

# 프로듀서할 토픽명
topic: numeric

# 공백 구분 없이 ","로 작성한다. 해당 tcore_id들로 메트릭 생성
tcore_id: 1037535,1037536,1037537,1037538,1037539,1037540,1037541,1037542,1037543,1037544

# 스케쥴링 주기 (ms 단위) [필수]
scheduled_cron: 30000

# tcore_id당 대기해야 할 시간 [필수]
detail_scheduled_cron: 3000

# 생성할 메트릭 디렉토리 경로
file_path: C:/Users/mobigen/Documents/예제메트릭

# 스케쥴링 동작 시간 [옵션]
execution_duration: 60000

# 프로듀서할 레코드 개수 [옵션]
app_send_msg_count : 1000

# 작동 기간 [옵션]
datetime_duration: 2023-05-31T10:00:00,2023-05-31T10:02:00
```


# installation process

## 파일
[metric-generator.tar](uploads/4b3257a95982e018a7dad4d067933bc8/metric-generator.tar)

## 압축 풀기
```
tar -xvf metric-generator.tar
```

## 옵션 설정
```
metric-generator/conf/ 경로에있는 application.yml 수정
```
## 메트릭 데이터 준비
```
file_path에 설정한 경로에 json 데이터 준비
```

## 서비스 실행
```
metric-generator/bin/start-simulator.sh
```

## 서비스 중단
```
metric-generator/bin/stop-simulator.sh
```


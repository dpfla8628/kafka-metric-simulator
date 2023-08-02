#### java version
8


#### 빌드 및 배포
```
gradle clean build jar
```
  
#### 실행
```
gradle run
```
#### 디버그 모드 실행
```
vscode - Gradle - application - run - debug
```

#### 배포 명령어
```
java -jar springboot-kafka-producer-0.0.1.jar --spring.config.location=[application.properties 파일 위치]
```


#### application.properties
- **server.port** : 서버의 포트
- spring.output.ansi.enabled: always로 설정하면 콘솔에서 뜨는 로그에 색이 입혀진다.
- **bootstrap-servers**: kafka 서버 및 포트 정보 ex) tcore-worker01:9092
- **topic** : kafka producer 하고자하는 토픽명
- **tcore_id** : 공백 구분 없이 ","로 작성한다. 해당 id로 json 파일 내 tcore_id가 업데이트 된다.
- **scheduled_cron**: 스케줄링 하고자하는 시간 ex) 600000 : 10분
- **file_path**: json파일이 위치하는 파일 위치 ex) /Data/conf
- **detail_scheduled_cron**: 로직 진행 시 한번에 input 되어 성능 상 문제가 발생하는 경우를 대비하여 tcore_id별 sleep 설정 ex) 3000 : 3초    
- **datetime_duration**: timestamp 값을 특정 구간 [start, end] 을 입력받아 start에서 end까지 지정된 주기로 데이터 생성하고 종료된다. 시작시간과 종료시간은 공백 없이 ","구분자로 입력한다.    
- **execution_duration_s**: 실행 시간(duration or timeout) 옵션 지정하면 시간 만큼 실행하고 종료 ex) 30 : 30초 후에 종료된다.    
- **app.send-msg-count**: kafka로 send 할 데이터 개수이다. 옵션을 지정하면 지정된 수 만큼 데이터 생성하고 종료한다.   
  


##### application.properties 파일 예시 (/conf/*.json)
server.port=10001    
spring.output.ansi.enabled: always     
bootstrap-servers=tcore-worker01:9092    
topic: numeric    
tcore_id: 1045823,1045850,1045821,1044638,1045822,1045820,1036575,1036578,1036581,1036587,1036677,1036920,...    
scheduled_cron: 600000 (10분)    
detail_scheduled_cron: 3000 (3초)      
file_path: /Users/yerimlee/Desktop/conf      
++ 20230801 영진 책임 요청으로 추가         
datetime_duration: 2023-08-01T11:05:00,2023-08-01T11:35:00      
execution_duration_s: 30 (초단위) : 30초      
app.send-msg-count : 1000      

---
       
##### 시뮬레이터의 역할 및 작동 순서   
0. producer하고자 하는 장비들을 application.properties의 "tcore_id"에 공백 없이 "," 으로 구분해서 입력해준다.   
1. properties에 입력한 "tcore_id"를 ","로 구분하여 추출한다.    
2. /conf/ 폴더 안에 있는 json파일을 모두 읽어들인다.    
3. 읽어온 json파일 값 중 tcore_id값을 1번에서 추출한 tcore_id들로 교체해준다.    
4. 읽어온 json파일 값 중 timestamp를 현재 시간으로 교체해준다.   
5. 데이터들을 원하는 topic의 server로 kafka producer한다.   
(server정보와 topic명은 application.properties에서 각각 "bootstrap-servers", "topic"으로 지정해준다).    
++ 스케줄링 주기는 properties의 "scheduled_cron"에서 설정해준다 (현재는 600000초(1시간)으로 설정해 두었습니다.)    
    
   
예시)   
tcore_id : 10개 (1,2,3,4,5,6,7,8,9,10)    
conf안에 json 파일 개수 : 2개 (test1.json, test2.json)    
(1-test1.json, 2-test1.json, 3-test1.json, 4-test1.json, 5-test1.json, 6-test1.json, 7-test1.json, 8-test1.json, 9-test1.json, 10-test1.json
1-test2.json, 2-test2.json, 3-test2.json, 4-test2.json, 5-test2.json, 6-test2.json, 7-test2.json, 8-test2.json, 9-test2.json, 10-test2.json)
   
=> 총 20번의 프로듀스가 진행됨    
    
##### conf json 파일 예시 (/conf/*.json)
{"fields":{"load1":55,"load15":55,"load5":55,"n_cpus":55,"n_users":55},"name":"system","tags":{"host":"OT3","send_time":"1676523176927","tcore_id":"1037129"},"timestamp":1676523176000}


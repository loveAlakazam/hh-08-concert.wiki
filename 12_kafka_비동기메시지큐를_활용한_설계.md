# 1. Kafka 기초 학습 및 활용

### **Apache Kafka**

공식문서에서는 Kafka를 이벤트 스트리밍 플랫폼 으로 정의합니다.

```md
Apache Kafka is an event streaming platform.
```

**Event Streaming Platform**

![12_event_streaming.png](./images/12_event_streaming.png)

이벤트(event)는 비즈니스 서비스에서 발생하는 사실을 의미합니다. 이벤트들을 실시간으로 수집/저장/전달/처리/확장/복원 기능을 모두 갖춘 시스템을 의미합니다. 예를들면 콘서트 예약, 예약된 좌석 결제 와 같은 비즈니스에서 발생한 상황들을 이벤트로 인식하고, 각 이벤트별로 스트리밍 데이터로 받아들여서 분석하는 것을 의미합니다. 따라서 이벤트 스트리밍 플랫폼은 다양한 시스템에서 발생하는 이벤트를 빠르고 효율적으로 수집하고 처리할 수 있는 환경을 제공합니다.

Kafka는 단순한 메시지 브로커를 넘어서 신뢰성있게 데이터를 실시간으로 저장/전파/처리 할 수 있는 분산이벤트 스트리밍 플랫폼입니다.

> Kafka의 특징

1. **대용량 처리**
2. **확장성**
3. **내구성**
4. **비동기 통신**
5. **실시간처리**
6. **유연한 소비모델**

<br>

## 1-1. Kafka 핵심 구성요소 용어 정리

![12_kafka_overview.png](./images/12_kafka_overview.png)

### Message = Event

- Kafka에서 메시지는 이벤트(event) 를 의미하며, 이벤트는 비즈니스에서 발생한 '사실/사건'을 의미합니다.
- Kafka에서 메시지는 Key, Value, Timestamp 와 같은 메타데이터로 구성되어있습니다.

---

### Broker

- MSA 관점에서의 브로커는 **실행된 카프카 애플리케이션 서버 1대** 를 의미합니다.
- 보통 하나의 클러스터당 3대 이상의 브로커로 구성하는 편입니다.

- Kakfa 3.0이전 - 주키퍼 Coordinator 가 필요함.
  - 주키퍼: 메타데이터(브로커아이디, 컨트롤러아이디) 저장.
  - Controller: 각 브로커에게 담당파티션 할당 수행. 브로커 정상 동작 모니터링 관리. 누가 컨트롤러인지는 주키퍼에 저장.
- Kafka 3.0이후 - 주키퍼없이 카프카만으로 활용됨

---

### Producer

- 메시지를 발행(write)하여 **Broker에게 전송하는 역할을 하는 서비스 애플리케이션/시스템** 을 의미합니다.
- Topic의 특정 파티션으로 메시지를 전송하여 실시간 데이터 스트리밍이나 로깅시스템에 활용됩니다.
- Producer는 효율적인 데이터 전송과 높은 처리량을 달성하기 위해 다양한 설정을 제공합니다.
- Topic에 대한 파티션이 여러개인 경우 Round Robbin 방식으로 데이터를 넣습니다.

---

### Consumer 와 Consumer Group

> Consumer

- 메시지를 구독하는 역할을 담당하는 클라이언트 입니다.
- **Broker로부터 특정 Topic의 파티션에서 메시지를 읽어와서** 애플리케이션에 필요한 처리를 수행합니다.
- Consumer의 역할은 Topic의 Partition으로부터 데이터를 Polling 합니다.
- Partition의 Offset 위치를 commit하여 기록합니다.
- Consumer는 Topic의 Partition의 개수만큼 할당이 가능합니다.

![12_consumer_group_1.png](./images/12_consumer_group1.png)
![12_consumer_group_2.png](./images/12_consumer_group2.png)

<br>

- Consumer Group 내 Consumer 가 Partition의 숫자보다 많으면 비활성화되는 Consumer 가 발생할 수 있습니다. (`Partition 개수 >= Consumer Group 개수`)

![12_consumer_group_3.png](./images/12_consumer_group3.png)

<br>

- Consumer가 Message를 읽어와도 Partition안에 있는 데이터들은 삭제되지 않고 Partition에 그대로 남습니다.

- Consumer Group 내 Consumer 한개에 장애가 생겨도 다른 Consumer들은 할당된 Partition으로 부터 데이터를 읽어올 수 있습니다.

- 각 Consumer 가 다른 파티션의 데이터를 독립적으로 처리할 수 있도록 합니다. 이는 전체 시스템의 병렬처리 능력과 효율성을 향상 시켜줍니다.

- Consumer가 실행이 중지되었을 가정할 때, 재실행하면 중지되었던 시점을 기억하여 시작위치부터 다시 복구하여 데이터처리가 가능해집니다.

<br>

> Consumer Group

- Consumer 들을 묶는 논리적인 그룹단위 입니다.
- 모든 Consumer들은 하나의 Consumer Group에 속해야합니다.
- Kafka에서는 특정 Partition에 대한 Offset 관리를 Consumer Group단위로 수행합니다.
- Consumer Group에 있는 Consumer들은 다른 Consumer Group에 영향을 미치지 않습니다. 1개의 Topic으로 들어온 데이터는 다양한 역할을 하는 Consumer들이 각자의 방식대로 처리됩니다.
  - Consumer Group별로 Topic별로 Offset을 나누어 저장하기 때문입니다.
  - 아래 그림으로 예를들면, Consumer Group1과 Consumer Group2 는 서로 영향을 미치지 않습니다.

![12_consumer_group_4.png](./images/12_consumer_group4.png)

---

### Topic / Partition / Offset

**Topic**

- Kafka에서 **특정한 데이터스트림이 들어갈 수 있는 공간** 을 의미합니다. 파일시스템의 폴더와 같은 역할을 합니다.
- 하나의 Topic에는 여러개의 Partition으로 구성하므로, 최소 1개의 Partition이 있어야합니다.
- Topic은 이름에 의해 구분됩니다.

<br>

**Particition**

- 각 Partition은 서로 독립적입니다.
- Topic을 구성하는 Partition은 정렬되어있습니다. Partition 안에 들어있는 메시지들은 Offset이 오름차순으로 정렬되어있습니다.
- Partition에 한번 쓰여진 데이터는 변경이 불가능합니다.
- Message 데이터에 Key값이 제공되지않으면 랜덤하게 Partition에 할당됩니다.

<br>

**Offset**

- 각 Partition을 구성하는 메시지 데이터에 부여된 고유번호를 의미하며, 0부터 시작합니다.
- Offset 은 토픽별로, 파티션별로 별개로 지정됩니다.
- Consumer가 어느지점까지 읽었는지 확인하기 위한 용도로 사용됩니다.
- Offset값은 Parition 마다 다를 수 있습니다.

> Consumer가 데이터를 읽어올 때, Offset 처리 순서 설정

1. `auto.offset.reset: earliest` : 가장 오래된 메시지 부터 먼저 읽기시작합니다. 아래 그림 예로는 Offset 값이 낮은 메시지부터 순차적으로 읽습니다. 밑의 그림의 예로들면 Offset이 0 -> 1 -> 2 순으로 메시지를 읽습니다.

![12_offset_earliest.png](./images/12_offset_earliest.png)

2. `auto.offset.reset: latest`: Patition 안에 이미 들어있는 메시지들은 읽지않고, 이후에 들어온 새로운 메시지를 먼저 읽습니다. 밑의 그림으로 예를 들면 Partition에 들어있는 Offset이 0,1,2 인 메시지들은 읽지않고, Producer에서 새로 발행한 메시지 3 -> 4 순으로 메시지를 읽습니다.

![12_offset_latest.png](./images/12_offset_latest.png)

<br>

> Offset 처리 방식

1. `enable.auto.commit: true (default)` : 비명시적 offset commit (자동커밋)

- partition으로부터 데이터를 가져온후에 특정 consumer가 종료되거나 rebalancing이 발생하게되면 데이터 유실 혹은 중복이슈가 발생할 수 있는 설정방법.

2. `enable.auto.commit: false` : 명시적 offset commit (수동커밋)

<br>

## 1-2. Kafka 는 무슨목적으로 사용할까?

![before_kafka.png](./images/12_before_kafka.png)
복잡한 데이터 파이프라인은 배포와 장애대응에 어렵고, 데이터 프로토콜이 여러종류일경우 프로토콜을 변경하려고 할 때 유지보수가 어려워지는 불편함이 있습니다.

![after_kafka.png](./images/12_after_kafka.png)
Kafka는 Producer 와 Consumer 간의 복잡한 데이터흐름들을 간결하게 나타냄으로써 문제를 해결했습니다.

Pub/Sub 모델의 메시지큐 형태를 갖추기때문에 Producer 와 Consumer 간의 결합도를 낮춰줍니다. 다양한 서비스간에서 발생하는 이벤트들을 빠르고 효율적으로 처리해줍니다.

<br>

> Kafka 사용 사례

1. 여러 서버의 로그 수집
2. 이벤트 기반 처리
3. IoT 센서 데이터 수집 및 실시간처리
4. 데이터 파이프라인
5. 사용자 행동 이벤트 기반 푸시/이메일 실시간 알림

---

### **Kafka는 왜 빠를까?**

> 👉 Append-Only-Log 구조의 디스크기반 순차쓰기 + Zero-Copy

1. **Append-Only Log 구조**

- **데이터가 항상 끝에 추가(append)되기만 하는 로그파일 구조** 입니다. 삭제나 중간 수정없이 **오직 순서대로 쓰기** 만 하는 구조를 의미합니다.
- Kafka는 Partition 단위로 로그파일을 유지하며, Producer가 전송한 메시지를 로그파일의 맨끝에 순차적으로 저장합니다.
- 메시지를 디스크에 순차적으로 기록하여 랜덤I/O가 없습니다. Random I/O(direct access)는 하드디스크의 드라이브의 플래터(원판)을 돌려서 읽어야할 데이터가 저장된 위치로 디스크 헤더를 이동시킨다음 다음데이터를 읽는 것을 의미합니다.
- Java Util의 ArrayList, ByteBuffer, FileChannel 등은 연속적인 메모리 배열 기반구조로 가지므로 데이터를 계속 추가하는 구조로 되어있습니다. 반면에, LinkedList의 경우에는 메모리가 불연속적이고 파편화되어있습니다. 따라서 ArrayList 와 Append-Only Log 의 동작방식이 매우 유사합니다.

<br>

2. **Zero Copy**

- 애플리케이션이 데이터를 처리하지 않고, **커널이 직접 디스크에서 네트워크 소켓으로 복사** 하는 기술을 의미합니다.
- Kafka에서는 `sendFile()` 시스템콜을 호출하여 디스크(데이터 브로커)에 저장된 메시지를 중간에 사용자 공간에 가져오지않고 곧바로 소켓으로 바로 전송합니다. 이로인해 복사단계가 최소화되어 CPU 사용을 최소화 시켜줍니다.

<br>

3. **Page Cache**

- OS 파일시스템의 캐시를 적극활용하여 디스크 I/O를 최소화하였습니다.

<br>

4. **Batch 처리 및 압축**

- 여러 메시지를 하나의 배치로 전송하여 네트워크 효율성을 극대화했습니다.

<br>

---

### **Kafka가 왜 처리량이 높을까?**

> 👉 수평확장구조 + 병렬처리모델

- **Partition 기반의 분산처리** :
  Topic이 여러개의 Partition으로 나눠져있기때문에 병렬처리가 가능합니다.

- **Producer/Consumer 병렬처리 가능** :
  Producer는 각 Partition에 병렬로 메시지를 전송하고, Consumer도 병렬로 메시지를 소비하기 때문입니다.

- **Clustering** :
  여러개의 Broker가 병렬로 Topic을 분산처리하여 수평확장이 가능하기 때문입니다.

<br>

---

### **Kafka가 왜 고가용성(high-availability) 일까?**

> 👉 Partition 복제 + 자동 장애 복구 메커니즘

- **Partition Replication (Topic Replication)**

  - Broker 개수에 따라서 Replication 개수가 제한됩니다.
  - 원본파티션은 Leader Partition 이고, 복제본 파티션은 Follower Partition 으로 정의합니다.
  - 그림의 예시로 들면 Broker가 3대면 replication이 3개 이므로, 파티션 partition#1 의 Leader Partition은 Broker1이 갖고있습니다. 2개로 구성합니다.
  - ISR(In-Sync-Replica) 는 Leader Partition과 Follower Partition 들의 합을 의미합니다.

![12_partition_replication.png](./images/12_partition_replication.png)

- **ISR (In-Sync-Replicas)**

- **리밸런싱 (Rebalancing)**

<br>

---

## 1-3. RabbitMQ vs Kafka 메시징큐 비교하기

![12_rabbitmq_vs_kafka.gif](./images/12_rabbitmq_vs_kafka.gif)

### **Message Queue**

![12_message_queue.png](./images/12_message_queue.png)

Message Queue는 서로다른 시스템간에 비동기적으로 메시지를 전달하기위한 중간 저장소(버퍼)를 의미합니다.

> Message Queue 의 특징

1. **일대일 메시지 전달** (Point-To-Point)
2. **비동기 처리**
3. **비결합성** (Decoupling)
4. **순서보장**
5. **확장성**
6. **재시도 및 오류처리**

<br>

---

### **Pub/Sub Pattern**

![12_pubsub_pattern.png](./images/12_pubsub_pattern.png)

Pub/Sub(Publish-Subscribe) 패턴은 발행자(Publisher)가 메시지를 Topic에 발행하고, 구독자(Subscriber)가 관심있는 주제를 구독하여 메시지를 받는 비동기 이벤트 메시징 모델입니다. 메시지큐와 달리 1개의 메시지를 여러 구독자에게 전달할 수 있습니다.

> Pub/Sub 패턴 특징

1. **발행자와 구독자의 분리** (Decoupling)
2. **확장성**
3. **비동기 처리**
4. **특정 Topic 기준으로 전달**
5. **브로드캐스팅**

<br>

|      항목       |                                RabbitMQ                                 |                Kafka                |
| :-------------: | :---------------------------------------------------------------------: | :---------------------------------: |
| **메시징 모델** | AMQP(Advanced Message Queuing Protocol)를 구현한 오픈소스 메시지 브로커 |       이벤트 스트리밍 플랫폼        |
|  **전송 방식**  |                메시지를 Consumer에게 PUSH 하는 PUSH 모델                | Consumer가 직접 Pull 하는 PULL 모델 |
| **메시지 저장** |                            소비후 삭제(POP)                             |         디스크에 지속 저장          |
|  **처리 순서**  |                              큐 단위 FIFO                               |          파티션 단위 FIFO           |
| **성능/처리량** |                          낮은 지연과 빠른 응답                          |      높은 확장성과 대용량처리       |

---

## 1-4. Kafka 활용중 발생하는 에러케이스에 대한 해결전략

### Kafka에서 토픽을 Consume 실패에 대한 해결전략 : DLT(Dead Letter Topic)

### Kafka에서 토픽을 Publish 실패에 대한 해결전략: Retry(재시도)

### Kafka에서 전략: Transaction Outbox Pattern 전략

### Kafka가 메시지 중복 처리하지 않게하려면 어떻게 해야할까?

### Kafka가 메시지 유실 처리하지 않게 하려면 어떻게 해야할까?

---

## 1-5. 데이터 멱등성 처리 전략 - idempotent Consumer

---

# 2. Kafka를 활용한 비즈니스 프로세스 개선

## 2-1. 문제

### 기존 프로세스 구조

### 기존 프로세스에서 예상가능한 문제점과 한계

## 2-2. 해결방안

### 원인 분석

> 1. 병렬성 처리 전략

> 2. 순차성 처리 전략

> 3. 중복처리 방지 전략

### Kafka 를 도입하여 콘서트시나리오 개선 설계안

### Producer, Partition, Consumer 수에 따른 카프카의 데이터 흐름 파악

### 성능 개선 지표

---

# 3. 결론

Apache Kafka에 대한 개념을 학습하고, 콘서트시나리오에서 EDA(Event Driven Architecture)을 적용했을 때의 한계를 Kafka 에서 해결을 했습니다.

---

> 참고자료

- [Apache kafka intro](https://kafka.apache.org/intro)
- [DEVOCEAN - Consumer 내부동작 원리와 구현](https://devocean.sk.com/community/detail.do?ID=165478&boardType=DEVOCEAN_STUDY&page=1)
- [Spring Docs - DLT Processing](https://docs.spring.io/spring-cloud-stream-binder-kafka/docs/current/reference/html/dlq.html#kafka-dlq-processing)
- [Microservice Architecture - Transactional Outbox Pattern](https://microservices.io/patterns/data/transactional-outbox.html)
- [우아콘2022 - 회원시스템 이벤트기반 아키텍쳐 구축하기](https://www.youtube.com/watch?v=b65zIH7sDug)
- [Kafka Producer와 Consumer 동작원리와 고가용성](https://curiousjinan.tistory.com/entry/kafka-producer-consumer-high-availability)
- [Kakao Tech Meet 2023 - 신뢰성있는 카프카 애플리케이션을 만드는 3가지 방법](https://www.youtube.com/watch?v=7_VdIFH6M6Q)
- [Microservice Architecture - Idempotent Consumer](https://microservices.io/patterns/communication-style/idempotent-consumer.html)
- [Microservice Architecture - Handling duplicate messages using the Idempotent consumer pattern](https://microservices.io/post/microservices/patterns/2020/10/16/idempotent-consumer.html)
- [Kafka에서 파티션 증가 없이 동시 처리량을 늘리는 방법 - Parallel Consumer](https://d2.naver.com/helloworld/7181840)
- [우아한 기술블로그 - 우리팀은 카프카를 어떻게 사용하고 있을까](https://techblog.woowahan.com/17386/)
- [Kafka 메시지 전송보장 방식 알아보기(At Most Once, At Least Once, Exactly Once)](https://curiousjinan.tistory.com/entry/kafka-message-delivery-guarantees)

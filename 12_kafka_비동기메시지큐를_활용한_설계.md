# 1. Kafka 기초 학습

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
- Consumer가 Message를 읽어와도 Partition안에 있는 데이터들은 삭제되지 않고 Partition에 그대로 남습니다.

- Consumer Group 내 Consumer 한개에 장애가 생겨도 다른 Consumer들은 할당된 Partition으로 부터 데이터를 읽어올 수 있습니다.

- 각 Consumer 가 다른 파티션의 데이터를 독립적으로 처리할 수 있도록 합니다. 이는 전체 시스템의 병렬처리 능력과 효율성을 향상 시켜줍니다.

- Consumer가 실행이 중지되었을 가정할 때, 재실행하면 중지되었던 시점을 기억하여 시작위치부터 다시 복구하여 데이터처리가 가능해집니다.

<br>

- Consumer는 Topic의 Partition의 개수만큼 할당이 가능합니다.
  - 하나의 파티션은 특정 Consumer Group 안에서 반드시 1개의 Consumer에게 할당되어야합니다.

![12_consumer_group_1.png](./images/12_consumer_group1.png)
![12_consumer_group_2.png](./images/12_consumer_group2.png)

<br>

- Consumer Group 내 Consumer 가 Partition의 숫자보다 많으면 비활성화되는 Consumer 가 발생할 수 있습니다.
  - (`Partition 개수 >= Consumer Group 개수`)

![12_consumer_group_3.png](./images/12_consumer_group3.png)

<br><br>

> Consumer Group

- Consumer 들을 묶는 논리적인 그룹단위 입니다.
- 모든 Consumer들은 하나의 Consumer Group에 속해야합니다.
- Kafka에서는 특정 Partition에 대한 Offset 관리를 Consumer Group단위로 수행합니다.
- Consumer Group에 있는 Consumer들은 다른 Consumer Group에 영향을 미치지 않습니다. 1개의 Topic으로 들어온 데이터는 다양한 역할을 하는 Consumer들이 각자의 방식대로 처리됩니다.
  - Consumer Group별로 Topic별로 Offset을 나누어 저장하기 때문입니다.
  - 아래 그림으로 예를들면, Consumer Group1과 Consumer Group2 는 서로 영향을 미치지 않습니다.

![12_consumer_group_4.png](./images/12_consumer_group4.png)

<br>

---

### **리밸런싱 (Rebalancing)**

Kafka에서 리밸런싱은 다음과 같은 상황에서 Consumer와 Partition의 할당관계를 재조정하는 과정입니다.

```md
- Consumer Group에 멤버 추가 / 제거할 때
- Broker 또는 Partition에서 장애가 발생할 때
- Topic의 파티션개수가 변경될 때
```

Partition이 다른 Consumer로 다시 할당되고, Consumer는 기존 Offset을 기준으로 메시지 소비를 이어갑니다.
다만, 리밸런싱 중에는 짧은 downtime으로 잠시동안 메시지를 소비하지 못할 수 있습니다.

Kafka는 `Sticky Assignor`, `Incremental Rebalance`, `Session Timeout 설정` 으로 리밸런싱의 부작용을 줄이는 기능을 제공하고 있습니다.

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
- 새로운 Consumer Group을 추가하면, 할당된 Partition 의 초기 Offset이 0으로 초기화합니다.

<br>

> Consumer가 데이터를 읽어올 때, Offset 처리 순서 설정

1. `auto.offset.reset: earliest` : 가장 오래된 메시지 부터 먼저 읽기시작합니다.

아래 그림 예로는 Offset 값이 낮은 메시지부터 순차적으로 읽습니다. 밑의 그림의 예로들면 Offset이 0 -> 1 -> 2 순으로 메시지를 읽습니다.

![12_offset_earliest.png](./images/12_offset_earliest.png)

2. `auto.offset.reset: latest`: Patition 안에 이미 들어있는 메시지들은 읽지않고, 이후에 들어온 새로운 메시지를 먼저 읽습니다.

아래 그림으로 예를 들면 Partition에 들어있는 Offset이 0,1,2 인 메시지들은 읽지않고, Producer에서 새로 발행한 신규 메시지 3 -> 4 순으로 메시지를 읽습니다.

![12_offset_latest.png](./images/12_offset_latest.png)

<br><br>

> Offset Commit 처리 방식

Offset 자동커밋 처리는 Consumer가 메시지를 어디까지 읽었는지(소비 완료지점)을 Kafka에게 알려주는 방식입니다.
이 커밋의 여부에 따라서 메시지 중복처리 방지나, 재처리 여부를 결정합니다.

1. `enable.auto.commit: true` (default) : 비명시적 offset commit (자동커밋)

- Kafka Consumer 가 주기적으로(`offset.interval.ms` 마다) 자동으로 현재 Offset을 커밋합니다.
- 메시지 처리량이 많고, 정확한 일관성이 덜 중요한 경우에 사용합니다.
- 메시지를 처리하기 전에 Offset이 커밋될 수 있어서 장애가 발생할때 **데이터 유실** 가능성이 있습니다.
- 이미 커밋된 메시지를 다시 재처리가 되므로, **중복처리** 가능성이 있습니다.

2. `enable.auto.commit: false` : 명시적 offset commit (수동커밋)

- Offset Commit을 개발자가 수동으로 제어하며, `commitSync()`, `commitAsync()` 호출이 필요합니다.
- 정확하게 처리완료후에 커밋을 하므로, 중복처리나 메시지 유실이 발생하지 않아서 높은 **정확성**을 보장합니다.
- 장애/실패 복구상황에서 재처리 가능성을 컨트롤할 수 있습니다.
- 커밋시점을 개발자가 관리하고 정해야하므로 코드 복잡도가 증가될 수 있습니다.

<br><br>

## 1-2. Kafka 는 무슨목적으로 사용할까?

![before_kafka.png](./images/12_before_kafka.png)
복잡한 데이터 파이프라인은 배포와 장애대응에 어렵고, 데이터 프로토콜이 여러종류일경우 프로토콜을 변경하려고 할 때 유지보수가 어려워지는 불편함이 있습니다.

<br>

![after_kafka.png](./images/12_after_kafka.png)
Kafka는 Producer 와 Consumer 간의 복잡한 데이터흐름들을 간결하게 나타냄으로써 문제를 해결했습니다.

Pub/Sub 모델의 메시지큐 형태를 갖추기때문에 Producer 와 Consumer 간의 결합도를 낮춰줍니다.

다양한 서비스간에서 발생하는 이벤트들을 빠르고 효율적으로 처리해줍니다.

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

**Partition Replication (Topic Replication)**

![12_partition_replication.png](./images/12_partition_replication.png)

- Broker 개수에 따라서 Replication 개수가 제한됩니다.
- 원본파티션은 Leader Partition 이고, 복제본 파티션은 Follower Partition 으로 정의합니다.

  - 그림의 예시로 들면 Broker가 3대면 replication이 3개 이므로, 파티션 partition#1 의 Leader Partition은 Broker1이 갖습니다. Broker2, Broker3은 각각 복제된 partition#1 Partition을 갖습니다.

- Producer가 Topic에 Partition에 메시지를 전달할 때, 주로 Leader Partition 에서 메시지 전달을 받습니다.

- Replication 개수가 많아지면 Broker의 리소스 사용량이 늘어날 수 있기때문에, Kafka에 들어오는 데이터와 저장시간 설정을해서 replication 개수를 정하는 편입니다. 대개 Broker가 3대 이상일때 Broker 개수와 동일한 replication = 3 을 권장하는 편입니다.

- 파티션 partition#1 의 Leader Partition을 보유한 Broker1 이 만일 장애가 발생한다고 가정했을때, 복제본인 Follower Partition을 가진 Broker에서 데이터 복구를 하게되며, 해당 Follower Partition은 Leader Partition으로 승계하게됩니다.

![12_partition_replication2.png](./images/12_partition_replication2.png)

<br><br>

**ISR (In-Sync-Replicas)**

- ISR(In-Sync-Replica) 는 **Leader Partition과 Follower Partition 들의 합** 을 의미합니다.
- 설정된 `acks` 옵션에 따라, **Producer 에서 생성된 메시지가 Kafka에서 안전하게 저장** 됐는지를 나타냅니다.

<br>

> acks 옵션

| acks 설정  | 의미                                                         |                                                      손실 가능성                                                       |
| :--------: | :----------------------------------------------------------- | :--------------------------------------------------------------------------------------------------------------------: |
|  `acks=0`  | Kafka가 저장 확인여부를 기다리지 않음                        |                                                메시지 손실 가능성 높음                                                 |
|  `acks=1`  | Leader Partition 에만 저장되면 성공처리                      | Follower Partition에 복제를 하지않고 응답하기때문에 Leader Partition을 가진 Broker에서 장애가 발생하면 손실될 수 있음. |
| `acks=all` | Leader Partition + Follow Partition 모두에 저장되면 성공처리 |                                                    메시지 손실 없음                                                    |

<br><br>

---

## 1-3. RabbitMQ vs Kafka 비교하기

![12_rabbitmq_vs_kafka.gif](./images/12_rabbitmq_vs_kafka.gif)

---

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

|      항목       | RabbitMQ                                                                | Kafka                               |
| :-------------: | :---------------------------------------------------------------------- | :---------------------------------- |
| **메시징 모델** | AMQP(Advanced Message Queuing Protocol)를 구현한 오픈소스 메시지 브로커 | 이벤트 스트리밍 플랫폼              |
|  **전송 방식**  | 메시지를 Consumer에게 PUSH 하는 PUSH 모델                               | Consumer가 직접 Pull 하는 PULL 모델 |
| **메시지 저장** | 소비후 삭제(POP)                                                        | 디스크에 지속 저장                  |
|  **처리 순서**  | 큐 단위 FIFO                                                            | 파티션 단위 FIFO                    |
| **성능/처리량** | 낮은 지연과 빠른 응답                                                   | 높은 확장성과 대용량처리            |

<br><br>

## 1-4. Kafka 활용중 발생하는 에러케이스에 대한 해결전략

### (Case 1) Kafka에서 Consumer가 메시지 처리를 하지 못할 경우 해결방안 - [DLT (Dead Letter Topic)](https://www.baeldung.com/kafka-spring-dead-letter-queue)

DLT(Dead Letter Topic) 은 Kafka의 Consumer에서 메시지 처리중에 실패가 발생했을 때, 실패한 메시지를 Topic이 아닌 사후처리용 Topic에 보내는 전략입니다. 실패가 발생하게되면 메시지를 버리지 않고, 나중에 따로 분석하거나 재처리할 수 있도록 별도의 공간에 보관하는 방식입니다.

> DLT를 사용하는 이유

- 문제 메시지 격리 & 애플리케이션 중단 방지
- 재처리 가능
- 문제 원인 제공하여 디버깅/분석
- 장애격리

> DLT 에 담을 수 있는 정보

- 에러메시지
- 예외 Stack Trace
- Original Topic 이름
- Consumer Group ID
- Offset 정보

<br>

### (Case 2) Kafka에서의 메시지 전달 보장 방식 - 메시지 중복전달/유실 방지를 위해서라면 어떻게 해야할까?

'메시지 전달 보장방식' 은 어떤 메시지가 몇번 전달됐는지를 보장하는 방식입니다. 애플리케이션이 데이터를 처리하거나 주고받을 때 '중복처리'나 '데이터 유실'을 어떻게 다루는지에 대해 결정해줍니다. Kafka에서는 '메시지 전달 보장방식'이 총 3가지가 있습니다.

|                방식                 | 설명                                                                                                                   |
| :---------------------------------: | :--------------------------------------------------------------------------------------------------------------------- |
|  **At Most Once** <br> (최대 한번)  | 딱 한번만 메시지를 전달합니다. **중복은 발생하지 않지만, 메시지가 유실될 수 있습니다.**                                |
| **At Least Once** <br> (최소 한번)  | 최소 한번 이상 메시지를 전달합니다. 메시지 유실은 없지만, **메시지의 중복전달**(두번 이상 전달) 이 발생할 수 있습니다. |
| **Exactly Once** <br> (정확히 한번) | 메시지가 정확히 딱 한번만 전달되도록 보장합니다. **메시지의 중복전달도 없고, 유실도 없습니다.** 다만, 성능이 느립니다. |

<br>

## 1-5. [Transaction Outbox Pattern 전략](https://microservices.io/patterns/data/transactional-outbox.html)

![12_transaction_outbox_pattern.png](./images/12_transaction_outbox_pattern.png)

- MSA에서 데이터베이스의 일관성과 메시지의 발행의 신뢰성을 보장하기 위한 디자인패턴 입니다.
- 서비스의 데이터 변경을 반영하는 이벤트를 Message Broker에 안전하게 발행하면서 트랜잭션의 일관성을 유지하고 장애상황에서도 데이터 손실을 방지하는데 중요한 역할을 담당합니다.
- 데이터베이스 트랜잭션과 이벤트발행을 안전하게 묶어서 관리할 수 있습니다.

> 이 패턴을 사용하는 이유는 다음과 같습니다.

1. 데이터의 일관성과 시스템 복원력 확보
2. 서비스간 느슨한 결합
3. 비동기적 확장성
4. 시스템 장애발생시 복구능력
5. Exactly Once 처리
6. 비즈니스 로직과 Kafka 이벤트 발행 분리
7. 데이터 일관성 유지 및 재발행 관리

<br>

## 1-6. 데이터 멱등성 처리 전략

> Idempotent Consumer/Producer 에 대한 자세한 원리는 아래 블로그를 확인하면 많이 도움이 됩니다.
>
> - [Idempotent Producer and Consumer](https://medium.com/@shesh.soft/kafka-idempotent-producer-and-consumer-25c52402ceb9)

### [Idempotent Consumer](https://microservices.io/patterns/communication-style/idempotent-consumer.html)

![12_idempotent_consumer.png](./images/12_idempotent_consumer.png)

- Consumer에서 중복처리를 방지합니다.

- 같은 메시지를 여러번 읽더라도 동일한 결과를 만들어내도록 처리하는 Consumer를 의미합니다. Idempotent Consumer 은 같은 메시지를 여러번 소비하는 문제(메시지 중복 처리)를 해결합니다.

- 처리한 메시지의 ID를 DB에 저장하고, 이미 처리된 메시지들은 무시하여 처리이력을 저장합니다.

- 중복메시지가 저장되지 않기위하여 Unique 제약조건을 설정하여 메시지에 고유식별자를 부여합니다.

- 예를 들면 동일한 예약ID가 있으면 처리하지 않도록 해야합니다.

<br>

### [Idempotent Producer](https://learn.conduktor.io/kafka/idempotent-kafka-producer/)

![12_idempotent_producer.png](./images/12_idempotent_producer.png)

- Producer 측에서 중복저장을 방지합니다.

- Idempotent Producer 는 Kafka에서 같은 메시지를 여러번 보내더라도, Broker가 딱 한번만 저장되도록 보장하는 전략을 의미합니다.

- 네트워크 문제, 타임아웃 등으로 Producer가 재시도(retry)를 하게되는데, 이때 같은 메시지가 Kafka에 여러번 저장될 위험이 있습니다. 중복으로 메시지가 전달되어 중복으로 저장될 가능성이 있는 이유는 Kafka는 기본적으로 **At Least Once** (최소 한번 혹은 두번 이상 메시지 전달) 방식으로 전송을 하기 때문입니다.

- Kafka에서는 Producer가 메시지를 전송하려고 할때, `Producer의 고유 ID` 와 `sequencee number`, `epoch` 정보를 함께 보냅니다.
  - `Producer의 고유 ID` : kafka가 부여하는 Producer들을 구분하기 위한 식별자 입니다.
  - `sequence number` : Producer가 특정 Partition에 보낸 메시지의 순서번호를 의미합니다.
    - 단, Partition의 Offset과 전혀 다른 개념이며, Offset은 Broker가 Partition에 메시지를 저장할때 부여하는 고유번호입니다.
  - `epoch` : 재시작 구분자 입니다.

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
- [conduktor kafkademy - idempotent kafka producer](https://learn.conduktor.io/kafka/idempotent-kafka-producer/)
- [Confluent - Apache Kafka Performance](https://developer.confluent.io/learn/kafka-performance/)
- [NetApp Instaclustr - kafka architecture](https://www.instaclustr.com/blog/apache-kafka-architecture/#:~:text=match%20at%20L232%20Leader%20The,for%20redundancy%20and%20failover%20purposes)
- [Idempotent Producer and Consumer](https://medium.com/@shesh.soft/kafka-idempotent-producer-and-consumer-25c52402ceb9)
- [우아콘2022 - 회원시스템 이벤트기반 아키텍쳐 구축하기](https://www.youtube.com/watch?v=b65zIH7sDug)
- [Kafka Producer와 Consumer 동작원리와 고가용성](https://curiousjinan.tistory.com/entry/kafka-producer-consumer-high-availability)
- [Kakao Tech Meet 2023 - 신뢰성있는 카프카 애플리케이션을 만드는 3가지 방법](https://www.youtube.com/watch?v=7_VdIFH6M6Q)
- [Microservice Architecture - Idempotent Consumer](https://microservices.io/patterns/communication-style/idempotent-consumer.html)
- [Microservice Architecture - Handling duplicate messages using the Idempotent consumer pattern](https://microservices.io/post/microservices/patterns/2020/10/16/idempotent-consumer.html)
- [Kafka에서 파티션 증가 없이 동시 처리량을 늘리는 방법 - Parallel Consumer](https://d2.naver.com/helloworld/7181840)
- [우아한 기술블로그 - 우리팀은 카프카를 어떻게 사용하고 있을까](https://techblog.woowahan.com/17386/)
- [Kafka 메시지 전송보장 방식 알아보기(At Most Once, At Least Once, Exactly Once)](https://curiousjinan.tistory.com/entry/kafka-message-delivery-guarantees)
- [Baeldung - Kafka Spring Dead Letter Queue](https://www.baeldung.com/kafka-spring-dead-letter-queue)

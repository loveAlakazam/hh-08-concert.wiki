# 1. Kafka 기초 학습 및 활용

## 1-1. Kafka 는 무슨목적으로 사용할까?

```
Apache Kafka is an event streaming platform.
```

Source 와 Target 간의 전송이 많아지면서 복잡한 데이터전송라인형태를 갖게되는데 이러한 복잡한 구조를 Kafka를 중심으로 간단하게 나타냄. 복잡한 데이터전송라인을 갖게되면 배포와 장애대응이 어려워진다. 프로토콜파편화가 심해지게되어 추후에 데이터프로토콜을 변경하려고할때 유지보수가 어려워진다. 링크드인에서 내부적으로 개발했다. 소스와 타겟의 결합도를 약하게해준다.

고성능 분산 이벤트 스트리밍 플랫폼 Pub/Sub 모델의 메시지 큐 형태로 동작하며, 분산환경에 특화되어있습니다.

- 카프카는 고가용성 => 데이터를 손실없이 복구
- 낮은 지연과 높은 처리량으로 데이터를 많이 처리

## 1-2. Kafka 핵심 구성요소 용어 정리

![12_kafka_overview.png](./images/12_kafka_overview.png)

### Broker

- 실행된 카프카 애플리케이션 서버 1대
- 클러스터당 3대 이상의 브로커로 구성
- Kakfa 3.0이전 - 주키퍼 Coordinator가 필요함.
  - 주키퍼: 메타데이터(브로커아이디, 컨트롤러아이디) 저장.
  - Controller: 각 브로커에게 담당파티션 할당 수행. 브로커 정상 동작 모니터링 관리. 누가 컨트롤러인지는 주키퍼에 저장.
- Kafka 3.0이후 - 주키퍼없이 카프카만으로 활용됨

### Message

### Producer

메시지를 브로커에 적재(발행)하는 서비스

### Consumer 와 Consumer Group

> Consumer

Consumer는 Subscribe 역할을 담당하는 클라이언트입니다.
Broker에 저장된 메시지를 가져오는 역할을 합니다.
데이터를 가져간다.

브로커에서 적재된 메시지를 읽어오는(구독) 서비스

> Consumer Group

개별 Consumer Client를 묶는 논리적인 그룹단위 입니다.
모든 Consumer는 하나의 Consumer Group에 속해야 합니다.

### Topic / Partition / Offset

**Topic**

- Kafka에서 특정한 데이터스트림이 들어갈 수 있는 공간을 의미합니다. 파일시스템의 폴더와 같은 역할을 합니다.
- 하나의 Topic에는 여러개의 Partition으로 구성하므로, 최소 1개의 Partition이 있어야합니다.
- 파티션은 offset이 0부터 시작합니다.
- Topic은 이름에 의해 구분됩니다.

<br>

**Particition**

- 각 Partition은 서로 독립적입니다.

<br>

**Offset**

- 각 파티션을 구성하는 record에 부여된 index를 의미한다.
- Offset값은 파티션마다 다를 수 있습니다.
- 순서는 속해있는 파티션에서만 보장이 됩니다.

> Consumer가 데이터를 읽어올 때, Offset 처리 순서 설정

1. `auto.offset.reset: earliest` : 가장 오래된 offset 레코드를 읽기 시작합니다.
2. `auto.offset.reset: latest`: 가장 최신 offset 레코드를 읽기 시작합니다.

> Offset 처리 방식

1. `enable.auto.commit: true (default)` : 비명시적 offset commit (자동커밋)

- partition으로부터 데이터를 가져온후에 특정 consumer가 종료되거나 rebalancing이 발생하게되면 데이터 유실 혹은 중복이슈가 발생할 수 있는 설정방법.

2. `enable.auto.commit: false` : 명시적 offset commit (수동커밋)

### Producer, Partition, Consumer 수에 따른 카프카의 데이터 흐름 파악

---

## 1-3. 왜 대용량 시스템에서 Kafka를 사용할까?

## 1-4. Redis Pub/Sub vs RabbitMQ vs Kafka 메시징큐 비교하기

### 공통점: Pub/Sub 패턴

### Redis Pub/Sub

### RabbitMQ

RabbitMQ는 AMQP(Advanced Message Queuing Protocol)을 구현한 오픈소스 메시지 브로커입니다.

### Kafka

## 1-5. Kafka의 특징

### Kafka가 왜 빠를까?

### Kafka가 왜 처리량이 높을까?

### Kafka가 왜 고가용성이 높을까?

---

## 1-6. Kafka 활용중 발생하는 에러케이스에 대한 해결전략

### Kafka에서 토픽을 Consume 실패에 대한 해결전략 : DLT(Dead Letter Topic)

### Kafka에서 토픽을 Publish 실패에 대한 해결전략: Retry(재시도)

### Kafka에서 전략: Transaction Outbox Pattern 전략

### Kafka가 메시지 중복 처리하지 않게하려면 어떻게 해야할까?

### Kafka가 메시지 유실 처리하지 않게 하려면 어떻게 해야할까?

## 1-7. 데이터 멱등성 처리 전략 - idempotent Consumer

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

### 성능 개선 지표

---

# 3. 결론

Apache Kafka에 대한 개념을 학습하고, 콘서트시나리오에서 EDA(Event Driven Architecture)을 적용했을 때의 한계를 Kafka 에서 해결을 했습니다.

---

<details>
<summary>참고 및 Kafka 활용자료</summary>
<div markdown="1">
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
</div>
</details>

## 목차

- [[동시성테스트1] 서로다른 2명이 좌석을 동시에 동일한 좌석을 예약을 했을때, 1명만 예약에 성공한다](#동시성테스트1-서로다른-2명이-좌석을-동시에-동일한-좌석을-예약을-했을때-1명만-예약에-성공한다)

- [동시성테스트2] 포인트는 충전과 사용을 동시에 나타낼 수 없다.

---

## **[동시성테스트1] 서로다른 2명이 좌석을 동시에 동일한 좌석을 예약을 했을때, 1명만 예약에 성공한다**

여기서 공유자원은 '좌석' 이며 2명의 유저의 예약신청은 트랜잭션이다.

### 낙관적락 적용시

> 테스트 실행시간: 1s 5ms

> 관련 커밋

- 낙관적락적용: [1a60c3c0](https://github.com/loveAlakazam/hh-08-concert/commit/1a60c3c0c4c5d4665cc18895805e162203b7613d)

- 좌석예약 업데이트쿼리가 1번만 실행됨

```shell
Hibernate:
update concert_seats
set
  concert_id=?,
  concert_date_id=?,
  created_at=?,
  deleted=?,
  is_available=?,
  number=?,
  price=?,
  reservation_id=?,
  updated_at=?,
  version=?  // 👈  자동으로 save에서 version이 업데이트됨
where id=? and version=?
```

<br>

### 비관적락 - `s-lock` 적용시

> 테스트 실행시간: 1s 132ms

> 관련 커밋

- 공유락(s-lock) 적용: [b74126b](https://github.com/loveAlakazam/hh-08-concert/commit/b74126b47fee3f4ed2f6fc78d6fc1139f403fca5)

`s-lock`(공유락)은 다른 트랜잭션은 읽기가 가능하다, 하지만 좌석상태의 변경이 이뤄지지 않는다.
그렇다면 왜 비관적락 `s-lock`은 이 테스트케이스에 적합하지 않은 락인지 그에 대한 이유를 찾아보자.

`s-lock`은 읽기락이며 다른트랜잭션들도 읽을 수 있다. 그래서 예약하려는 좌석정보조회에 락을 걸었고 이를 실제 SQL로 표현하면 다음과 같다.

- 실제 SQL 쿼리문

```sql
START TRANSACTION;

SELECT cs.*
FROM concert_seats as cs
WHERE cs.id = :id  LOCK IN SHARE MODE;
```

통합테스트 결과는 예상과 다르게 성공이 나왔다. 콘솔로그에서 SQL쿼리문의 로그를보면 2명의 사용자모두 공연좌석의 정보를 조회를 한다.

```shell
# 유저1 이 콘서트좌석정보를 조회함
Hibernate:
select
  cs1_0.id,cs1_0.concert_id,
  cs1_0.concert_date_id,
  cs1_0.created_at,
  cs1_0.deleted,
  cs1_0.is_available,
  cs1_0.number,
  cs1_0.price,
  cs1_0.reservation_id,
  cs1_0.updated_at
from concert_seats cs1_0
where cs1_0.id=? for share

# 유저2가 콘서트좌석정보를 조회함
Hibernate:
select
  cs1_0.id,
  cs1_0.concert_id,
  cs1_0.concert_date_id,
  cs1_0.created_at,
  cs1_0.deleted,
  cs1_0.is_available,
  cs1_0.number,
  cs1_0.price,
  cs1_0.reservation_id,
  cs1_0.updated_at
from concert_seats cs1_0
where cs1_0.id=? for share
```

내부로직을 일부를 수정했다. 좌석의 reserve() 에서 이미 예약된좌석은 예외를 발생하는 로직이 있는데 이 로직을 잠시 주석처리 후 테스트를 해봤다.

```java
public ConcertSeat extends BaseEntity {
    public void reserve() {
        // 이미 예약된 좌석
        // if( !isAvailable ) throw new BusinessException(ALREADY_RESERVED_SEAT);
        this.isAvailable = false;
 }
}
```

실패한 다른 트랜잭션에서 발생한 예외를 보면 `DataIntegrityViolationException` 이며 이 예외의 내용은 다음과 같다

```shell
could not execute statement [Duplicate entry '1' for key 'reservations.UKgkvtcnho475cr4f4xmqmv7t4d'] [insert into reservations (concert_id,concert_date_id,concert_seat_id,created_at,deleted,payment_id,reserved_at,status,temp_reservation_expired_at,updated_at,user_id) values (?,?,?,?,?,?,?,?,?,?,?)]
```

Duplicate entry 라고 나왔는데 결국은 concertSeatId = 1인 콘서트좌석 정보를 변경쿼리를 호출하려고하는 것이다. 즉 insert문의 실행중 쓰기 충돌이 발생한것이다. 여러 트랜잭션이 동시에 insert를 시도한 것이므로 데이터베이스에서는 실패가 나올 수 밖에 없다. 따라서 `s-lock`은 쓰기충돌을 막아줄 수 없다는걸 실습코드를 통해 알게됐다.

`s-lock` 의 특성상 다른트랜잭션도 `s-lock` 획득을 허용하며, 여러개의 트랜잭션들이 예약하려는 좌석을 읽는 것을 허용한다.
우연히 1개의 트랜잭션만이 먼저 update를 시도하게되어 테스트의 성공이 나왔지만, **실제로는 락을 가진 여러개의 트랜잭션들은 이 좌석이 비어있다고 판단하여 좌석의 정보를 변경하려고 쓰기접근을 수행하는 것이다.**

`s-lock`은 해당 데이터로우에 대해 동시에 읽기접근은 가능하지만, 쓰기접근을 할 때 충돌이 발생한다. 쓰기 충돌을 막는다는건 비관적락의 공유락과 배타락의 공통점이기도하다.

<br>

### 비관적락 - `x-lock` 적용시

> 테스트 실행시간: 1s 28ms

> 관련커밋

- 배타락(x-lock) 적용: [267cdcd](https://github.com/loveAlakazam/hh-08-concert/commit/267cdcda6ae7ce7d732add7f250b253f1e0c66f5)

예약을 하게되면 좌석의 상태값 변경이 필요해야되며 락을 가진 트랜잭션 외의 다른트랜잭션이 데이터변경을 막아야하기때문이다. 이 특징으로 인해 **데이터의 정합성**(데이터값들이 일치하는 상태)을 보장할 수 있다. `x-lock`(배타락)에서는 락을 획득한 트랜잭션은 해당데이터로우에 대해서 읽기/쓰기가 모두 가능하다. 한편 다른트랜잭션들은 락을 얻을때까지 기다린다. 심지어 다른트랜잭션들은 해당 데이터로우에 대해서 쓰기뿐만 제한되는게 아니라 읽기접근마저 제한된다. 비관락을 적용했을때도 동시성테스트는 성공을 했다.

<br>

### 낙관적락 VS 비관적락

비관적락은 데이터베이스의 물리적인 락이기때문에 데이터베이스 성능에 영향을 줄 수 있다. 특히 쓰기접근을 할때 대기를 할 수 있기 때문에 x-lock의 경우에는 모든 접근을 차단하기때문에 데드락과 락 대기, 커넥션 풀 고갈과 같은 사이드이펙트가 발생할 수 있다.

하지만 낙관적락은 실제락이 존재하지 않은 '논리적락'이다. version의 필드정보의 비교를 하여 version이 다르다면 저장시 예외가 발생하면 바로 First Fail로 빠른 실패예외처리해준다. 즉 논리레벨로 동시성을 제어할 수 있다는 것이다. 그래서 대용량트래픽에 적합하다.

세개의 락을 적용해서 동시 예약요청 인원수를 늘려서 테스트를 해본결과
인원수가 커질수록 낙관적락의 속도가 다른락보다 처리속도가 빠르다는걸 아래 코드를 통해서 확인했다.

> 테스트코드

```java
 @Test
 void 병렬요청_시간_응답을_기록한다() throws Exception {
  int threadCount = 20;
  ExecutorService executorService= Executors.newFixedThreadPool(threadCount);
  CountDownLatch latch = new CountDownLatch(threadCount);

  List<Future<Long>> results = new ArrayList<>();
  for (int i = 0; i < threadCount; i++) {
   final int index = i;
   results.add(executorService.submit(() -> {
    latch.countDown();
    latch.await();
    long start = System.currentTimeMillis();
    try {
     User user = userRepository.save(User.of("유저 " + index));
     reservationService.temporaryReserve(
      ReservationCommand.TemporaryReserve.of(user, sampleConcertSeat)
     );
    } catch (Exception ignored) {}
    return System.currentTimeMillis() - start;
   }));
  }
  executorService.shutdown();
  executorService.awaitTermination(10, TimeUnit.SECONDS);

  long avg = (long) results.stream().mapToLong(r -> {
   try { return r.get(); } catch (Exception e) { return 0; }
  }).average().orElse(0);

  log.info("평균 응답시간: {}ms", avg);
  assertTrue(avg > 0 , "체크완료");
}
```

> 동일한 테스트코드를 실행했을때 실행시간 락종류별로 결과 공유

이 테스트는 동시성이라기보다는 동일한테스트를 실행할때 락의 성능테스트이다. 동시요청자수는 threadCount 와 동일하며 threadCount를 증가시켰을 때 락의 실제실행시간을 비교하여 나타냈다.

- 동시요청자수 20명
  - 낙관적락: 146ms
  - 비관적락/공유락(s-lock): 202ms
  - 비관적락/배타락(x-lock): 212ms
- 동시요청자수 50명
  - 낙관적락: 324ms
  - 비관적락/공유락(s-lock): 339ms
  - 비관적락/배타락(x-lock): 389ms
- 동시요청자수 100명
  - 낙관적락: 591ms
  - 비관적락/공유락(s-lock): 636ms
  - 비관적락/배타락(x-lock): 761ms

성능상 비교해보면 `낙관적락` > `s-lock` > `x-lock` 순으로 결과를 나타낼 수 있다. 부가적으로 락을 설정하는 로직도 `version`을 추가하기만하면 되서 편리하다.

---

## **[동시성테스트2] 포인트는 충전과 사용을 동시에 나타낼 수 없다.**

### 낙관적락


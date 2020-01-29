# 스트림 처리의 기초
## 스트림 처리란
* 스트림 처리: 신규 데이터를 끊임없이 처리해 결과를 만들어내는 행위
* 배치 처리: 고정된 입력 데이터셋을 처리

## 스트림 처리의 핵심 설계 개념
### 연속형 처리와 마이크로 배치 처리
<img width="400" alt="One record at a time" src="https://user-images.githubusercontent.com/19989706/73357131-1d9a1980-42df-11ea-9fe2-08101b3dd280.png">

* 연속형 처리: 레코드별로 데이터를 처리
  * 장점: 신규 메시지에 즉시 반응하기 때문에 전체 입력량이 비교적 적을 때 가장 빠르게 응답
  * 단점: 레코드 단위 부하가 매우 크기 때문에 최대 처리량이 적다

<img width="440" alt="Microbatches of Dataframes" src="https://user-images.githubusercontent.com/19989706/73357140-1f63dd00-42df-11ea-976e-4597dd0d027e.png">

* 마이크로 배치: 입력 데이터를 작은 배치로 모으기 위해 대기
  * 장점: 배치 잡 실행 방식과 유사하게 다수의 분산 태스크를 이용해 각 배치를 병렬로 처리하기 때문에 처리량이 크다
  * 단점: 마이크로 배치를 모으기 위한 시간이 필요하므로 기본적인 지연시간이 발생한다

### 이벤트 시간과 처리 시간
* 이벤트 시간 (event time) 처리: 원천 시스템에서 각 레코드에 기록한 타임스탬프를 기반으로 데이터를 처리
  * 장점: 순서가 뒤섞여 들어오는 레코드를 실제 디바이스에서 생성된 순서대로 처리할 수 있다
  * 단점: 늦게 도착한 이벤트를 처리할 수 있도록 상태를 추적해야 한다
* 처리 시간 기준 (processing time) 처리: 스트리밍 애플리케이션에 레코드가 도착한 시간을 기반으로 처리
  * 장점: 프로세싱 서버와 생성 서버 간 동기화나 상태 추적이 필요 없는 가장 간단한 스트림 처리 방법 중 하나다
  * 단점: 일부 데이터가 늦게 도착했을 때 중요한 패턴을 인식하지 못할 수 있다

# 스파크 스트리밍
## 스파크의 스트리밍 API
### DStream API
<img width="700" alt="streaming-flow" src="https://user-images.githubusercontent.com/19989706/73357531-e5dfa180-42df-11ea-9399-6d4ccc76da88.png">

* DStream은 시간별로 도착한 데이터들의 연속적인 모음이며 내부적으로 각각의 DStream은 각 시간별로 도착한 RDD들의 연속적인 모음
* 맵, 리듀스 그리고 필터 같은 연산을 기반으로 하는 함수형 API를 제공
* 처리 시간 기준으로 동작
  * 이벤트 시간 기준으로 처리하고 싶은 경우에는 자체적으로 구현
* 마이크로 배치 형태로만 동작

### 구조적 스트리밍 (Structured Streaming)
<img width="700" alt="structured-streaming-stream-as-a-table" src="https://user-images.githubusercontent.com/19989706/73357561-f42dbd80-42df-11ea-9ba2-e336b664737b.png">

* 구조적 스트리밍은 스파크 SQL 엔진 기반의 스트림 처리 프레임워크이며 스파크의 구조적 API (DataFrame, Dataset, SQL)를 사용
* 구조적 스트리밍의 핵심 아이디어는 스트림 데이터를 데이터가 계속해서 추가되는 테이블처럼 다루는 것
* 함수형 연산을 효율적으로 처리할 수 있는 SQL 형태의 관계형 연산
* 이벤트 시간 데이터 처리를 지원
* 기본적으로 마이크로 배치 형태로 동작
  * 연속형 처리 모드 제한적인 지원 (spark 2.4v 기준)

## 핵심 개념
### 트랜스포메이션과 액션
**트랜스포메이션 (transformation)**
* 스파크의 데이터 구조는 불변성 (immutable)이며 데이터 구조를 변경하기 위해 사용하는 명령을 트랜스포메이션이라 부른다
* 트랜스포메이션 유형
<img width="200" alt="narrow dependency" src="https://user-images.githubusercontent.com/19989706/73358052-1ffd7300-42e1-11ea-8594-48059e424616.png">

* 좁은 의존성 (narrow dependency)
  * 좁은 트랜스포메이션은 각 입력 파티션이 하나의 출력 파티션에만 영향을 미친다
  * 모든 작업이 메모리에서 일어난다

<img width="200" alt="wide dependency" src="https://user-images.githubusercontent.com/19989706/73358116-47544000-42e1-11ea-982d-0eb20c0b3ba5.png">

* 넓은 의존성 (wide dependency)
  * 넓은 트랜스포케이션은 하나의 입력 파티션이 여러 출력에 영향을 미친다
  * 파티션을 교환하는 셔플 (shuffle)의 결과를 디스크에 저장한다

**액션 (action)**
* 액션은 일련의 트랜스포메이션으로부터 결과를 계산하도록 지시하는 명령
* 액션을 지정하면 스파크 잡이 시작된다

**지연 연산 (lazy evaluation)**
* 스파크가 연산 그래프를 처리하기 직전까지 기다리는 동작 방식
* 특정 연산 명령이 내려진 즉시 데이터를 수정하지 않고 원시 데이터에 적용할 트랜스포메이션 실행 계획을 생성하여 전체 데이터 흐름을 최적화한다
* 사용자는 트랜스포메이션을 사용해 논리적 실행 계획을 세울 수 있으며 실제 연산을 수행하려면 액션 명령을 내려야 한다

### 입력 소스
* 입력 소스로부터 스트리밍 방식으로 데이터를 얻는다

### 싱크
* 싱크로 스트림의 결과를 저장할 목적지를 명시한다

# 참고
* Spark: The Definitive Guide
* Spark Documentation: https://spark.apache.org/docs/latest/index.html
# Smart Emergency System (SES) 
> **AI 에이전트 기반 응급실 병렬 통화·매칭 시스템 — 이송 매칭을 '대화'로**


구급대원의 음성 입력을 실시간으로 구조화하고, AI 에이전트가 병원과 병렬로 통화해 수용 여부를 확인하는 병원 탐색·통화 자동화 시스템입니다.

[![Python](https://img.shields.io/badge/python-3.9%2B-blue.svg?logo=python&logoColor=white)](https://www.python.org/)
[![FastAPI](https://img.shields.io/badge/FastAPI-005571?logo=fastapi&logoColor=white)](https://fastapi.tiangolo.com/)
[![Streamlit](https://img.shields.io/badge/Streamlit-FF4B4B?logo=streamlit&logoColor=white)](https://streamlit.io/)
[![OpenAI](https://img.shields.io/badge/OpenAI-412991?logo=openai&logoColor=white)](https://openai.com/)
[![Deepgram](https://img.shields.io/badge/Deepgram-13EF93?logo=deepgram&logoColor=black)](https://deepgram.com/)
[![Twilio](https://img.shields.io/badge/Twilio-F22F46?logo=twilio&logoColor=white)](https://www.twilio.com/)

![SES 데모 화면](docs/main.png)

<h2>프로젝트 소개 <a href="[https://youtu.be/oX3BJtdw-wk](https://youtu.be/ExODNKLkzu4?si=LxBGc5yV9bd9Z8hN)"><img src="https://img.shields.io/badge/발표영상-FF0000?logo=youtube&logoColor=white" align="center" style="vertical-align:middle; margin-bottom:4px;"></a></h2>

> **핵심 타깃:** 현장에서 반복적인 병원 탐색·확인 과정에 시간을 소모하는 119 구급대원

응급 환자가 발생해도, 수용 가능한 병원을 찾기 위해 구급대원이 일일이 전화를 돌려야 하는 이른바 **'응급실 뺑뺑이'** 문제가 여전히 존재합니다.

- **반복적인 수작업 통화** — 병원 수용 가능 여부는 지금도 구급대원이 순차적으로 전화를 걸어 직접 확인하는 구조
- **실시간 정보의 한계** — 응급실 메시지·가용 병상 수가 제공되지만, 갱신 주기가 병원별로 다르고 수용 여부를 대체하지 못함
- **골든타임 손실** — 전체 이송 1,807,486건 중 현장 도착~출발까지 30분 초과가 68,883건(일평균 180여 건). 부산 10대 응급환자 사망사건(25.10.20)에서는 병원 수용까지 73분이 소요됨

SES는 이 과정을 **환자 정보 입력 → 병원 후보 탐색 → 자동 통화 → 수용 결과 반영**으로 이어지는 **AI 에이전트 기반 자동화 흐름**으로 재설계했습니다. 구급대원이 음성으로 환자 상태를 말하면 → 실시간 STT·LLM으로 정보를 구조화하고 → 증상·응급실 메시지 기반으로 갈 수 있는 병원만 선별한 뒤 → 단일/병렬 통화로 수용 가능 여부를 빠르게 확인합니다.

> **문제 정의:** 초기 주제는 '실시간 병상 정보·경로 기반 병원 추천'이었으나, 영등포 소방서 현장 인터뷰를 통해 **병상 정보가 제때 갱신되지 않아 결국 구급대원이 각 응급실에 직접 전화해 수용 여부를 확인한다**는 실제 병목을 확인하고, '병렬 자동전화 기반 수용 확인 자동화'로 주제를 전환했습니다.

> **핵심 차별점:** 병원에 새로운 시스템 도입이나 병상 정보 연동을 요구하지 않습니다. 기존 '유선 통화' 프로토콜을 그대로 유지한 채 구급대원을 대신해 AI가 전화를 걸기 때문에, 병원 참여 여부에 관계없이 병원 선택의 제한이 없습니다.





##  기술 스택

| 구분 | 기술 |
| --- | --- |
| Frontend | Streamlit |
| Backend | FastAPI |
| STT | Deepgram (nova-3) |
| LLM | OpenAI GPT-4o (병원 필터링) · GPT-4o-mini (환자 정보 추출) · GPT-realtime (병원 통화) |
| Telephony | Twilio Voice API |
| 외부 API | 국립중앙의료원 응급의료기관 정보 조회(E-gen) · Tmap(위치 정보) |
| 비동기/동시성 | asyncio, ThreadPoolExecutor (병렬 통화 및 실시간 I/O 처리) |
| 통신 | WebSocket, SSE (Server-Sent Events) |






## 주요 기능

### 1. 실시간 STT · LLM 기반 환자 정보 구조화
- Deepgram(nova-3)으로 음성을 실시간 전사하고, LLM이 발화 의미를 판단해 주호소·동반증상·활력징후·기본정보 필드로 **구조화**해 구급활동일지에 자동 입력합니다.
- 전체 발화를 매번 재분석하지 않고 **새로 입력된 발화(증분)만 JSON에 누적 업데이트하는 증분 처리 방식**으로 API 호출·토큰 비용과 처리 지연을 줄였습니다.
- FastAPI ↔ Streamlit을 **WebSocket/SSE**로 연결해 입력 결과가 실시간으로 화면에 반영됩니다.
- 항목 구성은 실제 구급대원 피드백과 구급대원·응급실 의료진의 인수인계 중요도를 참고했습니다.

### 2. AI 기반 병원 필터링
- 환자 증상과 국립중앙의료원 API의 실시간 응급실 메시지를 종합해, GPT-4o가 수용 불가능한 병원을 사전에 필터링합니다.
- **환각 방지 전처리** — 원본 JSON을 그대로 주입하지 않고 병원별 1행 단위 Pandas DataFrame으로 그룹화한 뒤 Markdown으로 변환·압축해 프롬프트에 전달, 정보 누락과 환각을 줄이고 토큰 비용을 절감합니다.
- 진료 가능 병원은 현재 위치 기준 가까운 순으로 정렬하고, 진료 불가 병원은 그 이유를 함께 제시합니다.

### 3. 병원 통화 자동화 (단일 / 병렬)
- Twilio Voice API와 GPT-realtime으로 AI가 병원과 자동 통화하며, 환자 정보를 바탕으로 의료진에게 수용 여부를 확인합니다.
- **단일 통화**뿐 아니라 가까운 순 N곳 또는 반경 N km 이내 병원에 동시에 거는 **병렬 통화**를 지원해 수용 여부를 빠르게 확인합니다.
- **ThreadPoolExecutor 기반 비동기 처리**로 다수 병원에 동시 발신해도 메인 프로세스·UI가 멈추지 않도록 설계했으며, 통화 상태·결과는 SSE로 대시보드에 실시간 반영됩니다.

### 4. HITL(Human In The Loop) 추가 질문 대응
- 병원이 환자 정보에 없는 내용을 추가로 물으면 **LLM Function Calling(Tool Call)** 으로 AI가 판단을 보류하고 질문을 구급대원 화면으로 라우팅합니다.
- 구급대원이 입력한 답변을 받아 AI가 다시 의료진에게 음성으로 전달합니다. 인간 개입 구조로 환각을 차단하고 의료 안정성을 확보했습니다.


## 구조도

| 실시간 STT 반영 로직 | 통화 자동화 로직 |
| :---: | :---: |
| ![STT](docs/stt.png) | ![통화](docs/single_call.png) |

## 시행착오

- **실시간 응답 안정화** — 매번 전사 전체를 LLM에 보내는 대신 새로 추가된 문장만 '증분' 방식으로 전송해 LLM 호출을 줄이고 응답을 안정화
- **의미 기반 필드 매칭** — LLM이 발화 의미를 판단해 주호소·동반증상·활력징후로 분류. 주호소는 생명 위협·처치/이송 의사결정에 가장 큰 영향을 준 것으로 매칭
- **LLM 병원명 오기입** — "가톨ic대학교은평성모병원" 같은 오기입을 토큰 유사도 기반 퍼지매칭으로 보정
- **Prompt 구조 설계** — 'Lost in the Middle' 등 논문을 참고해 전달 규칙·대화 프로세스·통화 예시를 배치한 최적 프롬프트 구성
- **통화 중 추가 질문 대처** — 제공받지 못한 정보를 병원이 물으면 Function Calling으로 구급대원에게 질문을 넘겨 답변을 받아오는 방식으로 해결
- **AI Agent 신뢰성 검증** — 음성 오인식, 불완전한 환자 정보, 병원 응답 지연 등 예외 상황을 가정해 반복 테스트하며, 기능 동작뿐 아니라 오류·누락 시의 결과까지 점검





## 설치 및 실행

### 사전 요구사항
- Python 3.9 이상 (권장 3.10)
- OpenAI API Key
- Deepgram API Key
- Twilio Account SID & Auth Token
- EMG API Key (국립중앙의료원 API) — [공공데이터포털](https://www.data.go.kr/data/15000563/openapi.do)에서 발급
- Tmap API Key (*필수는 아님, 위치 정보용)
- 로컬 개발·테스트 시 **ngrok** 필요


### 빠른 시작

```bash
# 1. 저장소 클론
git clone https://github.com/<your-account>/Smart-Emergency-System.git
cd Smart-Emergency-System

# 2. 가상환경 생성 및 활성화 (선택)
conda create --name SES_env python=3.10
conda activate SES_env

# 3. 패키지 설치
pip install -r requirements.txt

# 4. 환경 변수 설정 (.env.example 참고)
cp .env.example .env          # 아래 키들을 채우기
```

`.env` 예시:
```
OPENAI_API_KEY="your_openai_api_key"
DEEPGRAM_API_KEY="your_deepgram_api_key"
TWILIO_ACCOUNT_SID="your_twilio_account_sid"
TWILIO_AUTH_TOKEN="your_twilio_auth_token"
# ...
```

서버·프론트엔드는 각각 새 터미널에서 실행합니다.

```bash
# [터미널 1] ngrok 실행 (포트 5050 포워딩)
ngrok http 5050

# [터미널 2] Backend (FastAPI)
python fastapi_server.py

# [터미널 3] Frontend (Streamlit)
streamlit run app.py
```




## 팀 - Smart Emergency System (SES)

| 이름 | 역할 및 담당 업무 | GitHub |
| --- | --- | --- |
| **권성훈** (팀장) | 이원화된 필터링 로직 개발, A/B Test | [@rtjdgns](https://github.com/rtjdgns) |
| **김동이** | 실시간 STT·통화 로직 구현, Streamlit 음성 인터페이스 구축 | [@lalala139](https://github.com/lalala139) |
| **노유림** | AI Agent·백엔드 개발, 실시간 STT·LLM 정보 구조화 및 통화 자동화 로직 구현, Streamlit 음성 인터페이스 구축, 영상 제작 | [@yesurim](https://github.com/yesurim) |
| **이무규** | 데이터 파이프라인 구축, A/B Test, UI/UX 디자인, 영상 제작 | [@4682255](https://github.com/4682255) |



## 활용 공공데이터

응급실의 '일반 공지'와 '진료 불가 메시지'를 분리해 정밀 파싱하고, 갱신 주기가 늦은 정적 데이터의 한계를 실시간 API 호출로 보완했습니다.

| 제공 기관 | 데이터 | URL |
| --- | --- | --- |
| 공공데이터포털 | 국립중앙의료원 전국 응급의료기관 정보 조회 서비스 | https://www.data.go.kr/data/15000563/openapi.do |
| 중앙응급의료센터 | 내손안의 응급실 (응급실 병상 정보·메시지) | https://mediboard.nemc.or.kr/emergency_room_in_hand |



## 참고자료

- 소방청, 「2025년도 119구급서비스 통계연보」, https://www.nfa.go.kr/
- 나윤정·이경열, 「119구급대원과 응급실 의료진의 인수인계 항목 수행도 및 중요도의 차이」, 『한국응급구조학회지』 제25권 제1호, 105–124, 2021.04, https://doi.org/10.14408/KJEMS.2021.25.1.105
- Nelson Liu et al., "Lost in the Middle: How Language Models Use Long Contexts", Stanford/UC Berkeley, 2023



## License

이 프로젝트는 [MIT License](https://opensource.org/licenses/MIT)를 따릅니다.
프로젝트 내의 모든 코드와 문서는 자유롭게 수정 및 배포할 수 있습니다. 자세한 내용은 최상단 디렉토리의 `LICENSE` 파일을 확인해 주세요.

#  Smart Emergency System (SES)
> **구급대원을 위한 병원 탐색 및 프로세스 자동화 시스템**

[![Python Version](https://img.shields.io/badge/python-3.9%2B-blue.svg)](https://www.python.org/)
[![FastAPI](https://img.shields.io/badge/FastAPI-005571?style=flat&logo=fastapi)](https://fastapi.tiangolo.com/)
[![Streamlit](https://img.shields.io/badge/Streamlit-FF4B4B?style=flat&logo=streamlit&logoColor=white)](https://streamlit.io/)

##  프로젝트 개요
응급 환자 발생 시 수용 가능한 병원을 찾기 위해, 구급대원이 일일이 전화를 돌려야 하는 이른바 **'응급실 뺑뺑이'** 문제와 비효율을 해결하기 위해 기획되었습니다. 
 SES는 구급대원의 병원 탐색 프로세스를 효율화하고, 병원 결정까지 소요되는 시간을 획기적으로 단축하는 자동화 시스템입니다.

---

## 구조도 

| 실시간 STT 반영 로직 | 통화 자동화 로직 |
| :---: | :---: |
| ![alt text](image-4.png) | ![alt text](image-3.png) |

---

##  주요 기능 

### 1. 실시간 환자 정보 추출
* **Deepgram API (nova-3)** 를 활용하여 실시간 STT(Speech-to-Text)를 적용합니다.
* LLM을 통해 STT 결과 중 환자 정보만 추출하여 구급활동일지에 자동으로 입력합니다.

### 2. AI 기반 병원 필터링
* 환자의 증상과 **국립중앙의료원 API**의 실시간 응급실 메시지를 종합합니다.
* **GPT-4o** 모델이 수용 불가능한 병원을 사전에 필터링하여 병원 탐색 시간을 단축합니다.

### 3. 병원 통화 자동화
* **Twilio Voice API**와 **OpenAI GPT-realtime**을 이용해 AI가 주변 병원과 자동으로 통화를 진행합니다.
* 단일 통화뿐만 아니라 여러 병원에 동시다발적으로 전화를 거는, **병렬 통화**를 지원하여 환자 수용 가능 여부를 빠르게 확인합니다.

### 4. HITL(Human In The Loop), 추가 질문 대응
* 병원 측에서 환자에 대한 추가 정보를 요구할 경우, **Tool Call** 기능을 활용합니다.
* AI가 구급대원에게 해당 질문을 전달하고, 답변을 받아 다시 병원 측에 전달하는 양방향 소통을 지원합니다.

---

##  기술 스택 

### Frontend
* Streamlit

### Backend & API
* FastAPI
* **AI Models:** Deepgram (nova-3), OpenAI (GPT-4o-mini, GPT-4o, GPT-realtime)
* **Telephony:** Twilio Voice API
* **Async & Concurrency:** asyncio, ThreadPoolExecutor (병렬 통화 및 실시간 I/O 비동기 처리)

### Communication
* WebSocket, SSE (Server-Sent Events)

---

##  시작하기 

### 사전 요구사항 
* Python 3.9 이상
* OpenAI API Key
* Deepgram API Key
* Twilio Account SID & Auth Token
* EMG API KEY (국립중앙의료원 API)
* Tmap API KEY (*필수는 아님)

###  참고 사항 
* 본 프로젝트의 통화 자동화 로직은 [Twilio Speech Assistant 샘플 코드](https://github.com/twilio-samples/speech-assistant-openai-realtime-api-python)를 참고하여 작성되었습니다.
* 로컬에서 개발 및 테스트를 하려면 **ngrok**이 필요합니다. ngrok 및 Twilio 설정 방법은 위 참조 링크를 통해 확인해 주세요.
* EMG API KEY는 [공공데이터포털_국립중앙의료원 전국 응급의료기관 정보 조회 서비스](https://www.data.go.kr/data/15000563/openapi.do)에서 발급받으실 수 있습니다.
* Tmap API KEY는 위치 정보를 가져오기 위해 사용했습니다.

### 설치 및 실행 
```bash
# 1. 저장소 클론
git clone https://github.com/lalala139/Smart-Emergency-System.git
cd Smart-Emergency-System

# 2. 가상환경 생성 및 활성화 (선택사항)
conda create --name SES_env python=3.10
conda activate SES_env

# 3. 필요 패키지 설치
pip install -r requirements.txt

# 4. 환경 변수 설정
# .env 파일을 루트 디렉토리에 생성하고 아래 키들을 입력하세요.
# # (참고: .env.example 파일)
# OPENAI_API_KEY="your_openai_api_key"
# DEEPGRAM_API_KEY = "your_deepgram_api_key"
# TWILIO_ACCOUNT_SID ="your_twilio_account_sid"
# TWILIO_AUTH_TOKEN = "your_twilio_auth_token"
# ...

# 5. 서버 및 프론트엔드 실행
# (아래 3개의 명령어를 각각 새로운 터미널을 열어서 실행해 주세요.)

# [터미널 1] ngrok 실행 (포트 5050 포워딩)
ngrok http 5050

# [터미널 2] Backend (FastAPI) 실행
python fastapi_server.py

# [터미널 3] Frontend (Streamlit) 실행
streamlit run app.py
```

## 팀원
**ASAC 빅데이터 분석가 과정 9기 기업연계 프로젝트**

| 이름 | 역할 및 담당 업무 | GitHub Profile |
| :---: | :--- | :---: |
| **권성훈** | 이원화된 필터링 로직 개발, A/B Test | [@rtjdgns](https://github.com/rtjdgns) |
| **김동이** | 실시간 STT 및 통화 로직 구현, Streamlit 음성 인터페이스 구축 | [@lalala139](https://github.com/lalala139) |
| **노유림** | 실시간 STT 및 통화 로직 구현, Streamlit 음성 인터페이스 구축, 영상 제작 | [@yesurim](https://github.com/yesurim) |
| **이무규** | 데이터 파이프라인 구축, A/B Test, UI/UX 디자인, 영상 제작 | [@4682255](https://github.com/4682255) |

---

##  License
이 프로젝트는 [MIT License](https://opensource.org/licenses/MIT)를 따릅니다. 
프로젝트 내의 모든 코드와 문서는 자유롭게 수정 및 배포할 수 있습니다. 자세한 내용은 최상단 디렉토리의 `LICENSE` 파일을 확인해 주세요.
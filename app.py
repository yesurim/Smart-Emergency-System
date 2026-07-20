# 초기설정 및 import 
import streamlit as st
import streamlit.components.v1 as components
from streamlit_autorefresh import st_autorefresh
from streamlit_js_eval import get_geolocation
from streamlit_float import float_init
from deepgram_live_component import deepgram_live_transcriber
import time
import os
import copy
import json
import re
import requests
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from dotenv import load_dotenv
from openai import OpenAI
import utils
from threading import Thread, Event
from queue import Queue
import pandas as pd
from contextlib import contextmanager
import logging


# 로깅 기본 설정
logging.basicConfig(
    level=logging.INFO,  # 개발 중에는 DEBUG로 낮춰서 볼 수도 있습니다.
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger("SES_Streamlit")

# CSS 설정
def inject_css():
    st.markdown(
        """
        <style>
        /* Layout / Page spacing */
        .block-container {
            padding-top: 0rem !important;
            padding-bottom: 4rem !important;
        }
        div[data-testid="stHorizontalBlock"] {
            margin-top: 0rem !important;
        }
        /* Header (optional hide) */
        header[data-testid="stHeader"] {
            background-color: rgba(0,0,0,0);
            z-index: -1;
        }
        /* Buttons */
        div[data-testid="stButton"] button {
            height: 55px !important;
            padding-top: 0 !important;
            padding-bottom: 0 !important;
            display: flex !important;
            align-items: center !important;
            justify-content: center !important;
        }
        div[data-testid="column"]:nth-child(2) {
            padding-top: 8px !important;
        }
        .cc-label-row {
            display: flex;
            justify-content: space-between;
            align-items: baseline;
        }
        .cc-warn {
            color: #ff4b4b;
            font-size: 0.80rem;
            font-weight: 400;
        }
        </style>
        """,
        unsafe_allow_html=True,
    )


# ==================== 설정 ====================
st.set_page_config(
    page_title="통합 응급 이송 시스템",
    layout="wide",
    initial_sidebar_state="collapsed"
)
inject_css()
load_dotenv()
float_init()

# API Keys
OPENAI_API_KEY = os.getenv("OPENAI_API_KEY")
EMG_API_KEY = os.getenv("EMG_API_KEY")
TMAP_API_KEY = os.getenv("TMAP_API_KEY")
FASTAPI_SERVER_URL = os.getenv('FASTAPI_SERVER_URL', 'http://localhost:5050')

# Client
client = OpenAI(api_key=OPENAI_API_KEY)

# Twilio 테스트용 전화번호 
TEST_PHONE_NUMBERS = [
    "",
]

# ==================== 캐싱 함수 ====================
@st.cache_data(ttl=3600*24, show_spinner=False)
def load_hospital_list():
    url = "http://apis.data.go.kr/B552657/ErmctInfoInqireService/getEgytListInfoInqire"
    data = utils.fetch_api_data(url, {'serviceKey': EMG_API_KEY, 'Q0': '서울특별시', 'numOfRows': '400'})
    return [h for h in data if h.get('dutyEmclsName') != '응급실운영신고기관']

@st.cache_data(ttl=300, show_spinner=False)
def load_mediboard_data():
    return utils.fetch_mediboard_lookup(region_code="11")


# ==================== 세션 상태 초기화 ====================
def initialize_session_state():
    """세션 상태 초기화 (한 곳에 모아서 관리)"""
    # Deepgram Browser Mic state
    if 'dg_session_id' not in st.session_state:
        st.session_state.dg_session_id = str(uuid.uuid4())
    
    if 'is_recording' not in st.session_state:
        st.session_state.is_recording = False
    
    if 'last_transcript' not in st.session_state:
        st.session_state.last_transcript = ""
    
    if "last_applied_data" not in st.session_state:
        st.session_state.last_applied_data = {}
    
    if "last_ui_sync_ts" not in st.session_state:
        st.session_state.last_ui_sync_ts = 0.0
    
    if "last_synced_patient_data" not in st.session_state:
        st.session_state.last_synced_patient_data = {}
    
    if 'sse_listener' not in st.session_state:
        st.session_state.sse_listener = None
    
    if 'call_sse_listeners' not in st.session_state:
        st.session_state.call_sse_listeners = {}
    
    if 'analysis_done' not in st.session_state:
        st.session_state.analysis_done = False
    
    if 'available_hospitals' not in st.session_state:
        st.session_state.available_hospitals = []
    
    if 'unavailable_hospitals' not in st.session_state:
        st.session_state.unavailable_hospitals = []
    
    if 'call_results' not in st.session_state:
        st.session_state.call_results = {}
    
    if 'pending_hospital_questions' not in st.session_state:
        st.session_state.pending_hospital_questions = []
    
    # HITL(병원 추가질문) 답변용 Deepgram 상태
    if 'hitl_active_qid' not in st.session_state:
        st.session_state.hitl_active_qid = None
    
    if 'hitl_is_recording' not in st.session_state:
        st.session_state.hitl_is_recording = False
    
    if 'hitl_dg_session_map' not in st.session_state:
        st.session_state.hitl_dg_session_map = {}
    
    if 'hitl_last_transcript_map' not in st.session_state:
        st.session_state.hitl_last_transcript_map = {}
    
    if 'hitl_sse_listener' not in st.session_state:
        st.session_state.hitl_sse_listener = None
    
    if 'hitl_sse_session_id' not in st.session_state:
        st.session_state.hitl_sse_session_id = None
    
    if 'calling_in_progress' not in st.session_state:
        st.session_state.calling_in_progress = set()
    
    if 'session_ids' not in st.session_state:
        st.session_state.session_ids = {}
    
    if 'patient_data' not in st.session_state:
        st.session_state.patient_data = {
            'gender': '',
            'age': '',
            'guardian': '',
            'vitals': {},
            'cc': '',
            'symptoms': '',
            'mechanism': '',
            'mental_status': '',
            'onset_time': '',
            'extra_request': '',
            'past_history': ''
        }
    
    # 기본정보 입력 여부(필드별)
    for _k in ("gender_touched", "age_touched", "guardian_touched"):
        if _k not in st.session_state:
            st.session_state[_k] = False
    
    for _k in ["use_bp", "use_pulse", "use_resp", "use_temp", "use_spo2", "use_glucose"]:
        if _k not in st.session_state:
            st.session_state[_k] = False
    
    if "voice_vital_warnings" not in st.session_state:
        st.session_state.voice_vital_warnings = []
    
    if 'address' not in st.session_state:
        st.session_state['address'] = None
    
    if 'lat' not in st.session_state:
        st.session_state['lat'] = None
    
    if 'lon' not in st.session_state:
        st.session_state['lon'] = None
    
    if "patient_baseline" not in st.session_state:
        st.session_state.patient_baseline = copy.deepcopy(st.session_state.patient_data)
    
    if "data_started" not in st.session_state:
        st.session_state.data_started = False
    
    # 일괄 통화(병렬 발신) 상태
    if 'bulk_queue' not in st.session_state:
        st.session_state.bulk_queue = []
    if 'bulk_running' not in st.session_state:
        st.session_state.bulk_running = False
    if 'bulk_idx' not in st.session_state:
        st.session_state.bulk_idx = 0
    if 'bulk_last_call_ts' not in st.session_state:
        st.session_state.bulk_last_call_ts = 0.0
    if 'bulk_done_shown' not in st.session_state:
        st.session_state.bulk_done_shown = False
    if 'bulk_max_parallel' not in st.session_state:
        st.session_state.bulk_max_parallel = int(os.getenv("BULK_MAX_PARALLEL", "3"))
    if 'bulk_hospital_names' not in st.session_state:
        st.session_state.bulk_hospital_names = set()
    if 'bulk_futures' not in st.session_state:
        st.session_state.bulk_futures = {}

# 초기화 실행
initialize_session_state()

def _mark_touched(flag_key: str):
    st.session_state[flag_key] = True

def _normalize(v):
    if v is None:
        return ""
    if isinstance(v, str):
        return v.strip()
    return v

def detect_data_started():
    """초기 baseline 대비해서 'cc를 제외한' 어떤 값이라도 바뀌면 True"""
    base = st.session_state.patient_baseline
    pd = st.session_state.patient_data

    keys_to_watch = [
        "gender", "age", "guardian",
        "symptoms", "mechanism", "mental_status",
        "onset_time", "past_history", "extra_request",
    ]

    for k in keys_to_watch:
        if _normalize(pd.get(k)) != _normalize(base.get(k)):
            return True

    if isinstance(pd.get("vitals"), dict) and pd.get("vitals"):
        return True

    return False

if (not st.session_state.data_started) and detect_data_started():
    st.session_state.data_started = True


# ==================== SSE 리스너 (백그라운드 스레드) ====================
class SSEListener:
    def __init__(self, session_id: str, fastapi_url: str):
        self.session_id = session_id
        self.url = f"{fastapi_url}/stt/stream/{session_id}"
        self.queue = Queue()
        self.stop_event = Event()
        self.thread = None
        self.response = None
        self.last_seen = time.time()  # 생존 확인용 변수 추가
        
    def __del__(self):
        # 화면이 새로고침되면 자동으로 연결을 끊음
        self.stop()
        
    def start(self):
        self.stop_event.clear()
        self.thread = Thread(target=self._listen, daemon=True)
        self.thread.start()
        logger.info(f"[SSE] 리스너 시작: {self.session_id}")
        
    def stop(self):
        self.stop_event.set()
        # 네트워크 통신 객체가 있으면 강제로 소켓을 닫아버림 (스레드 즉시 종료)
        if self.response:
            try:
                self.response.close()
            except:
                pass
        if self.thread:
            self.thread.join(timeout=2)
        logger.info(f"[SSE] 리스너 중지")
        
    def _listen(self):
        """SSE 이벤트 수신 (별도 스레드)"""
        try:
            # with 문으로 변경하고 self.response에 연결 객체를 할당
            with requests.get(self.url, stream=True, timeout=None) as response:
                self.response = response
                for line in response.iter_lines():
                    if self.stop_event.is_set():
                        break
                    # 15초 이상 UI가 부르지 않으면 새로고침된 것으로 간주하고 스레드 종료
                    if time.time() - self.last_seen > 15:
                        logger.info(f"[SSE] UI 연결 끊김, 스레드 자동 종료")
                        break
                    
                    if line:
                        decoded = line.decode('utf-8')
                        
                        if decoded.startswith('data: '):
                            try:
                                data = json.loads(decoded[6:])
                                self.queue.put(data)
                                logger.debug(f"[SSE 수신] type={data.get('type', 'unknown')}")
                            except json.JSONDecodeError:
                                pass
                            
        except Exception as e:
            logger.error(f"[SSE 오류] {e}", exc_info=True)
            
    def drain(self):
        """큐에 쌓인 SSE payload를 모두 꺼내서 리스트로 반환"""
        out = []
        try:
            while True:
                out.append(self.queue.get_nowait())
        except Exception:
            pass
        return out

    def get_latest(self):
        """큐에서 최신 데이터 가져오기"""
        latest = None
        while not self.queue.empty():
            latest = self.queue.get()
        return latest


# ==================== Call SSE 리스너 (병원 통화 상태) ====================
class CallSSEListener:
    def __init__(self, call_session_id: str, fastapi_url: str):
        self.call_session_id = call_session_id
        self.url = f"{fastapi_url}/call/stream/{call_session_id}"
        self.queue = Queue()
        self.stop_event = Event()
        self.thread = None
        self.response = None
        self.last_seen = time.time()  # 생존 확인용 변수 추가
        
    def __del__(self):
        # 소멸자 추가: 화면이 새로고침되면 자동으로 연결을 끊음
        self.stop()
        
    def start(self):
        self.stop_event.clear()
        self.thread = Thread(target=self._listen, daemon=True)
        self.thread.start()
        logger.info(f"[CALL SSE] 리스너 시작: {self.call_session_id}")

    def stop(self):
        self.stop_event.set()
        # 3. 네트워크 통신 객체가 있으면 강제로 소켓을 닫아버림 (스레드 즉시 종료)
        if self.response:
            try:
                self.response.close()
            except:
                pass
        logger.info(f"[CALL SSE] 리스너 중지 요청: {self.call_session_id}")

    def _listen(self):
        """통화 상태/질문 SSE 수신 (별도 스레드)"""
        try:
            with requests.get(self.url, stream=True, timeout=None) as r:
                self.response = r  # self.response에 연결 객체를 할당
                r.raise_for_status()
                current_event = ""
                for line in r.iter_lines(decode_unicode=True):
                    if self.stop_event.is_set():
                        break
                    
                    # 15초 이상 UI가 부르지 않으면 새로고침된 것으로 간주하고 스레드 종료
                    if time.time() - self.last_seen > 15:
                        logger.info(f"[SSE] UI 연결 끊김, 스레드 자동 종료")
                        break

                    if not line:
                        continue

                    if line.startswith('event:'):
                        current_event = line.split(':', 1)[1].strip()
                        continue

                    if not line.startswith('data:'):
                        continue

                    raw = line.split(":", 1)[1].lstrip()
                    if not raw:
                        continue

                    try:
                        obj = json.loads(raw)
                        if isinstance(obj, dict) and not obj.get("type") and current_event:
                            obj["type"] = current_event
                            obj["event"] = obj.get("event") or current_event
                        self.queue.put(obj)
                        try:
                            t = obj.get("type") if isinstance(obj, dict) else ""
                            if t and t not in ("keepalive",):
                                logger.info(f"[CALL SSE 수신] sid={self.call_session_id} type={t}")
                        except Exception:
                            pass
                    except Exception:
                        pass
        except Exception as e:
            logger.error(f"[CALL SSE 오류] {e}", exc_info=True)

    def drain(self):
        """큐에 쌓인 SSE payload를 모두 꺼내서 리스트로 반환"""
        out = []
        try:
            while True:
                out.append(self.queue.get_nowait())
        except Exception:
            pass
        return out


# =========================
# Vitals Range Policy
# =========================
VITAL_HARD = {
    "systolic_bp": (0, 350),
    "diastolic_bp": (0, 250),
    "pulse_rate": (0, 300),
    "resp_rate": (0, 80),
    "body_temp": (25.0, 45.0),
    "blood_glucose": (0, 2000),
    "spo2": (0, 100),
}

VITAL_WARN = {
    "systolic_bp": (70, 200),
    "diastolic_bp": (40, 120),
    "pulse_rate": (30, 200),
    "resp_rate": (8, 30),
    "body_temp": (35.0, 41.0),
    "blood_glucose": (50, 500),
    "spo2": (85, 100),
}

VITAL_LABEL = {
    "systolic_bp": "수축기 혈압",
    "diastolic_bp": "이완기 혈압",
    "pulse_rate": "맥박",
    "resp_rate": "호흡수",
    "body_temp": "체온",
    "blood_glucose": "혈당",
    "spo2": "SpO₂",
}

VITAL_UNIT = {
    "systolic_bp": "mmHg",
    "diastolic_bp": "mmHg",
    "pulse_rate": "bpm",
    "resp_rate": "/min",
    "body_temp": "°C",
    "blood_glucose": "mg/dL",
    "spo2": "%",
}

def hard_in_range(name: str, val) -> bool:
    """HARD 범위(렌더 보호) 안인지"""
    if val is None:
        return False
    lo, hi = VITAL_HARD[name]
    try:
        return lo <= val <= hi
    except Exception:
        return False

def warn_outside_messages(name: str, val):
    """WARN 범위 밖이면 경고 메시지 문자열 반환(아니면 None)"""
    if val is None:
        return None
    lo, hi = VITAL_WARN[name]
    try:
        if val < lo or val > hi:
            unit = VITAL_UNIT.get(name, "")
            label = VITAL_LABEL.get(name, name)
            return f" {label} {val}{unit}은(는) 정상 범위({lo}~{hi}{unit}) 밖입니다. 오타/측정값을 확인하세요."
    except Exception:
        pass
    return None

# 함수 정의 로직
# ==================== 음성 추출값 반영 함수 (분리) ====================
def _to_int(x):
    if x is None or isinstance(x, bool):
        return None
    if isinstance(x, (int, float)):
        try:
            return int(x)
        except Exception:
            return None
    s = str(x)
    m = re.search(r"-?\d+", s.replace(",", ""))
    return int(m.group()) if m else None

def _to_float(x):
    if x is None or isinstance(x, bool):
        return None
    if isinstance(x, (int, float)):
        try:
            return float(x)
        except Exception:
            return None
    s = str(x).replace(",", "")
    m = re.search(r"-?\d+(?:\.\d+)?", s)
    return float(m.group()) if m else None

def _warn_voice(msg: str):
    st.session_state.voice_vital_warnings.append(msg)
    st.session_state.voice_vital_warnings = st.session_state.voice_vital_warnings[-20:]

def _set(key: str, value):
    st.session_state[key] = value


def _apply_basic_info(extracted_data: dict, pd: dict) -> bool:
    """기본 정보 적용 (성별, 나이, 보호자)"""
    changed = False
    
    if extracted_data.get("gender") in ["남", "여"]:
        if pd.get("gender") != extracted_data["gender"]:
            pd["gender"] = extracted_data["gender"]
            _set("gender_radio", extracted_data["gender"])
            changed = True
            logger.debug(f"[반영] 성별: {extracted_data['gender']} → gender_radio")

    if extracted_data.get("age"):
        if pd.get("age") != extracted_data["age"]:
            pd["age"] = extracted_data["age"]
            _set("age_select", extracted_data["age"])
            changed = True
            logger.debug(f"[반영] 나이: {extracted_data['age']} → age_select")

    if extracted_data.get("guardian") in ["O", "X"]:
        guardian_text = "O (동행)" if extracted_data["guardian"] == "O" else "X (미동행)"
        if pd.get("guardian") != extracted_data["guardian"]:
            pd["guardian"] = extracted_data["guardian"]
            _set("guardian_radio", guardian_text)
            changed = True
            logger.debug(f"[반영] 보호자: {guardian_text} → guardian_radio")
    
    return changed


def _apply_symptoms(extracted_data: dict, pd: dict) -> bool:
    """증상 정보 적용 (주호소, 동반증상, 손상기전, 의식상태, 발병시각, 과거력, 추가요청)"""
    changed = False
    
    if extracted_data.get("cc"):
        if pd.get("cc") != extracted_data["cc"]:
            pd["cc"] = extracted_data["cc"]
            _set("cc_manual", extracted_data["cc"])
            changed = True
            logger.debug(f"[반영] 주호소: {extracted_data['cc']} → cc_manual")

    if extracted_data.get("symptoms"):
        if pd.get("symptoms") != extracted_data["symptoms"]:
            pd["symptoms"] = extracted_data["symptoms"]
            _set("sym_manual", extracted_data["symptoms"])
            changed = True
            logger.debug(f"[반영] 동반증상: {extracted_data['symptoms']} → sym_manual")

    if extracted_data.get("mechanism"):
        if pd.get("mechanism") != extracted_data["mechanism"]:
            pd["mechanism"] = extracted_data["mechanism"]
            _set("mech_manual", extracted_data["mechanism"])
            changed = True
            logger.debug(f"[반영] 손상기전: {extracted_data['mechanism']} → mech_manual")

    if extracted_data.get("mental_status"):
        if pd.get("mental_status") != extracted_data["mental_status"]:
            pd["mental_status"] = extracted_data["mental_status"]
            _set("ment_manual", extracted_data["mental_status"])
            changed = True
            logger.debug(f"[반영] 의식상태: {extracted_data['mental_status']} → ment_manual")

    if extracted_data.get("onset_time"):
        if pd.get("onset_time") != extracted_data["onset_time"]:
            pd["onset_time"] = extracted_data["onset_time"]
            _set("onset_manual", extracted_data["onset_time"])
            changed = True
            logger.debug(f"[반영] 발병시각: {extracted_data['onset_time']} → onset_manual")

    if extracted_data.get("past_history"):
        if pd.get("past_history") != extracted_data["past_history"]:
            pd["past_history"] = extracted_data["past_history"]
            _set("past_history_manual", extracted_data["past_history"])
            changed = True
            logger.debug(f"[반영] 과거력: {extracted_data['past_history']} → past_history_manual")

    if extracted_data.get("extra_request"):
        if pd.get("extra_request") != extracted_data["extra_request"]:
            pd["extra_request"] = extracted_data["extra_request"]
            _set("extra_request_main", extracted_data["extra_request"])
            changed = True
            logger.debug(f"[반영] 추가요청: {extracted_data['extra_request']} → extra_request_main")
    
    return changed


def _apply_vitals(extracted_data: dict, pd: dict) -> bool:
    """활력징후 적용 (혈압, 맥박, 호흡, 체온, SpO2, 혈당)"""
    changed = False
    vitals = extracted_data.get("vitals") or {}
    
    if not isinstance(vitals, dict) or not vitals:
        return False

    # 혈압
    sbp = _to_int(vitals.get("systolic_bp"))
    dbp = _to_int(vitals.get("diastolic_bp"))
    if sbp is not None or dbp is not None:
        if sbp is None or dbp is None:
            _warn_voice(" 음성 혈압은 수축/이완이 함께 있어야 반영돼요. (예: 혈압 120/80)")
            logger.debug(f"[불완전] 혈압: sbp={sbp}, dbp={dbp}")
        else:
            if hard_in_range("systolic_bp", sbp) and hard_in_range("diastolic_bp", dbp):
                pd["vitals"]["systolic_bp"] = sbp
                pd["vitals"]["diastolic_bp"] = dbp
                _set("systolic_manual", sbp)
                _set("diastolic_manual", dbp)
                _set("use_bp", True)
                changed = True
                logger.debug(f"[반영] 혈압: {sbp}/{dbp}")
            else:
                _warn_voice(f"수축: {sbp}/ 이완: {dbp}는 입력 허용 범위를 벗어나 반영하지 않았어요.")
                logger.debug(f"[HARD 범위밖] 혈압 {sbp}/{dbp}")

    # 맥박
    pr = _to_int(vitals.get("pulse_rate"))
    if pr is not None:
        if hard_in_range("pulse_rate", pr):
            pd["vitals"]["pulse_rate"] = pr
            _set("pulse_manual", pr)
            _set("use_pulse", True)
            changed = True
            logger.debug(f"[반영] 맥박: {pr}")
        else:
            lo, hi = VITAL_HARD["pulse_rate"]
            _warn_voice(f"맥박 {pr}은 입력 허용 범위({lo} ~ {hi})를 벗어나 반영하지 않았어요.")
            logger.debug(f"[HARD 범위밖] 맥박 {pr}")

    # 호흡
    rr = _to_int(vitals.get("resp_rate"))
    if rr is not None:
        if hard_in_range("resp_rate", rr):
            pd["vitals"]["resp_rate"] = rr
            _set("resp_manual", rr)
            _set("use_resp", True)
            changed = True
            logger.debug(f"[반영] 호흡: {rr}")
        else:
            lo, hi = VITAL_HARD["resp_rate"]
            _warn_voice(f"호흡수 {rr}은 입력 허용 범위({lo} ~ {hi})를 벗어나 반영하지 않았어요.")
            logger.debug(f"[HARD 범위밖] 호흡 {rr}")

    # 체온
    bt = _to_float(vitals.get("body_temp"))
    if bt is not None:
        bt = round(bt, 1)
        if hard_in_range("body_temp", bt):
            pd["vitals"]["body_temp"] = bt
            _set("temp_manual", bt)
            _set("use_temp", True)
            changed = True
            logger.debug(f"[반영] 체온: {bt}")
        else:
            lo, hi = VITAL_HARD["body_temp"]
            _warn_voice(f"체온 {bt}°C는 입력 허용 범위({lo} ~ {hi})를 벗어나 반영하지 않았어요.")
            logger.debug(f"[HARD 범위밖] 체온 {bt}")

    # SpO2
    sp = _to_int(vitals.get("spo2"))
    if sp is not None:
        if hard_in_range("spo2", sp):
            pd["vitals"]["spo2"] = sp
            _set("spo2_manual", sp)
            _set("use_spo2", True)
            changed = True
            logger.debug(f"[반영] SpO2: {sp}")
        else:
            lo, hi = VITAL_HARD["spo2"]
            _warn_voice(f"SpO₂ {sp}%는 입력 허용 범위({lo} ~ {hi})를 벗어나 반영하지 않았어요.")
            logger.debug(f"[HARD 범위밖] SpO2 {sp}")

    # 혈당
    glu = _to_int(vitals.get("blood_glucose"))
    if glu is not None:
        if hard_in_range("blood_glucose", glu):
            pd["vitals"]["blood_glucose"] = glu
            _set("glucose_manual", glu)
            _set("use_glucose", True)
            changed = True
            logger.debug(f"[반영] 혈당: {glu}")
        else:
            lo, hi = VITAL_HARD["blood_glucose"]
            _warn_voice(f" 혈당 {glu}은 입력 허용 범위({lo} ~ {hi})를 벗어나 반영하지 않았어요.")
            logger.debug(f"[HARD 범위밖] 혈당 {glu}")
    
    return changed


def apply_extracted_to_state(extracted_data: dict):
    """LLM 추출 데이터를 UI 위젯에 반영 (메인 함수)"""
    if not extracted_data:
        return False

    if "voice_vital_warnings" not in st.session_state:
        st.session_state.voice_vital_warnings = []
    if "ui_vital_warnings" not in st.session_state:
        st.session_state.ui_vital_warnings = []

    pd = st.session_state.patient_data
    if "vitals" not in pd or not isinstance(pd.get("vitals"), dict):
        pd["vitals"] = {}

    changed = False
    changed = _apply_basic_info(extracted_data, pd) or changed
    changed = _apply_symptoms(extracted_data, pd) or changed
    changed = _apply_vitals(extracted_data, pd) or changed

    if changed:
        logger.debug(f"[UI 업데이트] 반영 완료: {list(extracted_data.keys())}")
        st.session_state.last_synced_patient_data = copy.deepcopy(st.session_state.patient_data)

    return changed


def toggle_recording():
    """녹음 시작/중지 (SSE 먼저 연결)"""
    st.session_state.is_recording = not st.session_state.is_recording
    
    if st.session_state.is_recording:
        if st.session_state.sse_listener is None:
            st.session_state.sse_listener = SSEListener(
                st.session_state.dg_session_id,
                FASTAPI_SERVER_URL
            )
            st.session_state.sse_listener.start()
            time.sleep(1.0)
            logger.info(" 녹음 시작")
    else:
        logger.info("녹음 중지")
        if st.session_state.sse_listener:
            st.session_state.sse_listener.stop()
            st.session_state.sse_listener = None


def commit_widgets_to_patient_data():
    """위젯 state -> patient_data 확정 저장"""
    pd = st.session_state.patient_data
    
    if st.session_state.get("gender_touched", False) and 'gender_radio' in st.session_state:
        pd['gender'] = st.session_state['gender_radio']
    if st.session_state.get("age_touched", False) and 'age_select' in st.session_state:
        pd['age'] = st.session_state['age_select']
    if st.session_state.get("guardian_touched", False) and 'guardian_radio' in st.session_state:
        pd['guardian'] = 'O' if st.session_state['guardian_radio'].startswith('O') else 'X'

    pd['cc'] = st.session_state.get('cc_manual', pd.get('cc', ''))
    pd['symptoms'] = st.session_state.get('sym_manual', pd.get('symptoms', ''))
    pd['mechanism'] = st.session_state.get('mech_manual', pd.get('mechanism', ''))
    pd['mental_status'] = st.session_state.get('ment_manual', pd.get('mental_status', ''))
    pd['onset_time'] = st.session_state.get('onset_manual', pd.get('onset_time', ''))
    pd['past_history'] = st.session_state.get('past_history_manual', pd.get('past_history', ''))
    pd['extra_request'] = st.session_state.get('extra_request_main', pd.get('extra_request', ''))
    
    v = {}
    if st.session_state.get("use_bp", False):
        sbp = st.session_state.get("systolic_manual", None)
        dbp = st.session_state.get("diastolic_manual", None)
        if sbp is not None and dbp is not None:
            v["systolic_bp"] = int(sbp)
            v["diastolic_bp"] = int(dbp)

    if st.session_state.get("use_pulse", False):
        pr = st.session_state.get("pulse_manual", None)
        if pr is not None:
            v["pulse_rate"] = int(pr)

    if st.session_state.get("use_resp", False):
        rr = st.session_state.get("resp_manual", None)
        if rr is not None:
            v["resp_rate"] = int(rr)

    if st.session_state.get("use_temp", False):
        temp = st.session_state.get("temp_manual", None)
        if temp is not None:
            v["body_temp"] = float(temp)

    if st.session_state.get("use_spo2", False):
        spo2 = st.session_state.get("spo2_manual", None)
        if spo2 is not None:
            v["spo2"] = int(spo2)

    if st.session_state.get("use_glucose", False):
        glu = st.session_state.get("glucose_manual", None)
        if glu is not None:
            v["blood_glucose"] = int(glu)

    pd["vitals"] = v


@st.cache_resource(show_spinner=False)
def get_http_executor():
    max_workers = int(os.getenv("HTTP_POOL_WORKERS", "10"))
    return ThreadPoolExecutor(max_workers=max_workers)

BULK_CALL_INTERVAL_SEC = float(os.getenv("BULK_CALL_INTERVAL_SEC", "0.5"))


def get_effective_status(call_status: dict) -> str:
    """서버 상태 우선, UI 상태 fallback"""
    return (call_status.get("server_status")
            or call_status.get("ui_status")
            or call_status.get("status")
            or "")

def get_effective_reason(call_status: dict) -> str:
    return (call_status.get("server_reason")
            or call_status.get("ui_reason")
            or call_status.get("reason")
            or "")

def build_patient_payload():
    """FastAPI /make_call에 보낼 환자 정보 payload (통일)"""
    return {
        "성별": st.session_state.patient_data['gender'],
        "나이": st.session_state.patient_data['age'],
        "보호자_동행_여부": st.session_state.patient_data['guardian'],
        "활력징후": st.session_state.patient_data.get('vitals', {}),
        "주호소": st.session_state.patient_data.get('cc', ''),
        "동반증상": st.session_state.patient_data.get('symptoms', ''),
        "손상기전": st.session_state.patient_data.get('mechanism', ''),
        "의식상태": st.session_state.patient_data.get('mental_status', ''),
        "추가요청": st.session_state.patient_data.get('extra_request', ''),
        "발병시각": st.session_state.patient_data.get('onset_time', ''),
        "과거력": st.session_state.patient_data.get('past_history', '')
    }

def _submit_make_call(phone_number: str, patient_payload: dict) -> dict:
    """ThreadPool에서 실행되는 /make_call HTTP 요청"""
    try:
        resp = requests.post(
            f"{FASTAPI_SERVER_URL}/make_call",
            json={
                "patient_info": patient_payload,
                "phone_number": phone_number or ""
            },
            timeout=10
        )
        if resp.status_code == 200:
            data = resp.json()
            return {"ok": True, "session_id": data.get("session_id")}
        return {"ok": False, "error": f"HTTP {resp.status_code}"}
    except Exception as e:
        return {"ok": False, "error": str(e)}


def submit_human_answer_to_server(call_session_id: str, question_id: str, answer: str) -> dict:
    """병원 추가 질문에 대한 구급대원 답변 전달"""
    try:
        url = f"{FASTAPI_SERVER_URL}/call/human_answer/{call_session_id}"
        resp = requests.post(
            url,
            json={"question_id": question_id or "", "answer": answer or ""},
            timeout=10,
        )
        if resp.ok:
            data = resp.json() if resp.text else {}
            if isinstance(data, dict) and data.get("ok", True):
                return {"ok": True}
            return {"ok": False, "error": f"unexpected response: {data}"}
        return {"ok": False, "error": f"HTTP {resp.status_code}"}
    except Exception as e:
        return {"ok": False, "error": str(e)}


@contextmanager
def _swap_session_state(key: str, value):
    """특정 key의 st.session_state 값을 잠깐 바꿨다가 원복"""
    existed = key in st.session_state
    old = st.session_state.get(key)
    st.session_state[key] = value
    try:
        yield
    finally:
        if existed:
            st.session_state[key] = old
        else:
            st.session_state.pop(key, None)


def start_hitl_recording(question_id: str, call_session_id: str):
    """병원 추가질문 답변을 Deepgram(브라우저 마이크)로 받기 시작"""
    if st.session_state.get('is_recording'):
        st.session_state.is_recording = False

    st.session_state.hitl_active_qid = question_id
    st.session_state.hitl_is_recording = True

    m = st.session_state.get('hitl_dg_session_map') or {}
    if not m.get(question_id):
        safe_call = (call_session_id or 'call').replace(' ', '')
        m[question_id] = f"hitl-{safe_call}-{question_id}-{uuid.uuid4().hex[:6]}"
    st.session_state.hitl_dg_session_map = m

    try:
        old = st.session_state.get('hitl_sse_listener')
        if old:
            old.stop()
    except Exception as e:
        logger.error(f'[HITL SSE] old listener stop error: {e}')

    dg_sid = m.get(question_id)
    if dg_sid:
        try:
            fastapi_url = FASTAPI_SERVER_URL.rstrip('/')
            listener = SSEListener(dg_sid, fastapi_url)
            listener.start()
            st.session_state.hitl_sse_listener = listener
            st.session_state.hitl_sse_session_id = dg_sid
        except Exception as e:
            logger.error(f'[HITL SSE] start listener error: {e}')
            st.session_state.hitl_sse_listener = None
            st.session_state.hitl_sse_session_id = None

def stop_hitl_recording():
    """HITL 답변용 녹음 중지"""
    st.session_state.hitl_is_recording = False

def stop_hitl_sse_listener():
    """HITL 전사용 SSE 리스너 중지"""
    lst = st.session_state.get('hitl_sse_listener')
    if lst:
        try:
            lst.stop()
        except Exception as e:
            logger.error(f'[HITL SSE] stop listener error: {e}')
    st.session_state.hitl_sse_listener = None
    st.session_state.hitl_sse_session_id = None

# 통화로직 및 UI
def start_next_bulk_call_async() -> bool:
    """일괄 통화 큐에서 다음 병원 1곳에 대해 /make_call 요청을 비동기로 시작"""
    if not st.session_state.bulk_running:
        return False

    q = st.session_state.bulk_queue
    i = st.session_state.bulk_idx
    if i >= len(q):
        st.session_state.bulk_running = False
        return False

    h = q[i]
    hospital_name = h.get('dutyName', f"병원_{i+1}")

    if hospital_name in st.session_state.bulk_futures:
        st.session_state.bulk_idx += 1
        return True

    st.session_state.calling_in_progress.add(hospital_name)
    st.session_state.call_results[hospital_name] = {
        "ui_status": "requesting",
        "ui_reason": "",
        "server_status": "",
        "server_reason": "",
        "time": datetime.now().strftime("%H:%M:%S"),
        "phone": h.get('dutyTel1', ''),
        "distance": f"{h.get('straight_dist', 0):.1f}km" if 'straight_dist' in h else ""
    }

    executor = get_http_executor()
    patient_payload = build_patient_payload()
    future = executor.submit(_submit_make_call, h.get('dutyTel1', ''), patient_payload)
    st.session_state.bulk_futures[hospital_name] = future

    st.session_state.bulk_idx += 1
    return True

def process_bulk_futures() -> bool:
    """완료된 /make_call HTTP 요청 Future 처리"""
    changed = False
    done_hospitals = []
    for hospital_name, fut in list(st.session_state.bulk_futures.items()):
        if not fut.done():
            continue
        done_hospitals.append(hospital_name)
        try:
            result = fut.result()
        except Exception as e:
            result = {"ok": False, "error": str(e)}

        if result.get("ok") and result.get("session_id"):
            session_id = result["session_id"]
            st.session_state.session_ids[hospital_name] = session_id
            ensure_call_sse_listener(session_id)
            st.session_state.call_results[hospital_name]["ui_status"] = "requesting"
            changed = True
        else:
            st.session_state.call_results[hospital_name]["ui_status"] = "failed"
            st.session_state.call_results[hospital_name]["ui_reason"] = result.get("error", "전화 연결 실패")
            st.session_state.calling_in_progress.discard(hospital_name)
            changed = True

    for hospital_name in done_hospitals:
        st.session_state.bulk_futures.pop(hospital_name, None)

    return changed

def start_bulk_calls_up_to_parallel() -> bool:
    """병렬 제한까지 가능한 만큼 발신 시작"""
    if not st.session_state.bulk_running:
        return False

    now = time.time()
    if (now - st.session_state.bulk_last_call_ts) < BULK_CALL_INTERVAL_SEC:
        return False

    active_bulk = len([
        nm for nm in st.session_state.calling_in_progress
        if nm in st.session_state.bulk_hospital_names
    ])

    slots = max(0, int(st.session_state.bulk_max_parallel) - active_bulk)

    started_any = False
    for _ in range(slots):
        started = start_next_bulk_call_async()
        if started:
            started_any = True
        else:
            break

    if started_any:
        st.session_state.bulk_last_call_ts = now

    if st.session_state.bulk_idx >= len(st.session_state.bulk_queue):
        st.session_state.bulk_running = False

    return started_any

def ensure_call_sse_listener(call_session_id: str):
    """해당 통화 세션의 SSE 리스너 보장"""
    if not call_session_id:
        return
    if call_session_id in st.session_state.call_sse_listeners:
        return
    listener = CallSSEListener(call_session_id, FASTAPI_SERVER_URL)
    st.session_state.call_sse_listeners[call_session_id] = listener
    listener.start()

def drain_call_sse_events():
    """Call SSE 큐를 비우면서 병원별 call_results 즉시 갱신"""
    changed = False
    terminal = {"accepted", "rejected", "ended", "failed"}

    sid_to_hosp = {sid: hosp for hosp, sid in st.session_state.session_ids.items()}

    def _purge_pending_questions_for_sid(call_sid: str, status: str = ""):
        """통화 종료시 미응답 질문 UI에서 제거"""
        try:
            pending = st.session_state.get("pending_hospital_questions") or []
            if not pending:
                return False

            removed_qids = []
            kept = []
            for q in pending:
                if not isinstance(q, dict):
                    kept.append(q)
                    continue
                if q.get("session_id") == call_sid and not q.get("answered", False):
                    qid = q.get("question_id")
                    if qid:
                        removed_qids.append(qid)
                else:
                    kept.append(q)

            if not removed_qids:
                return False

            st.session_state.pending_hospital_questions = kept

            hosp = sid_to_hosp.get(call_sid)
            if hosp:
                cs = st.session_state.call_results.setdefault(hosp, {})
                cs.pop("pending_question", None)
                cs.pop("pending_question_id", None)
                cs["updated_at"] = datetime.now().isoformat(timespec="seconds")

            active_qid = st.session_state.get("hitl_active_qid")
            if active_qid and active_qid in removed_qids:
                try:
                    stop_hitl_recording()
                    stop_hitl_sse_listener()
                except Exception:
                    pass
                st.session_state.hitl_active_qid = None

            try:
                dg_map = st.session_state.get("hitl_dg_session_map") or {}
                last_map = st.session_state.get("hitl_last_transcript_map") or {}
                for qid in removed_qids:
                    st.session_state.pop(f"hitl_answer_{qid}", None)
                    dg_map.pop(qid, None)
                    last_map.pop(qid, None)
                st.session_state.hitl_dg_session_map = dg_map
                st.session_state.hitl_last_transcript_map = last_map
            except Exception:
                pass

            logger.info(f"[HITL] call ended({status}) -> purged {len(removed_qids)} pending question(s) for sid={call_sid}")
            return True
        except Exception as e:
            logger.error(f"[HITL] purge pending error: {e}")
            return False

    def _dedup_pending(qid: str, sid: str) -> bool:
        """이미 같은 질문이 pending에 있으면 True"""
        try:
            for q in st.session_state.pending_hospital_questions:
                if q.get("question_id") == qid and q.get("session_id") == sid:
                    return True
        except Exception:
            pass
        return False

    for sid, listener in list(st.session_state.call_sse_listeners.items()):
        listener.last_seen = time.time()  # 생존 신고 갱신
        payloads = listener.drain()
        if not payloads:
            continue

        for payload in payloads:
            if not payload or not isinstance(payload, dict):
                continue

            ptype = (payload.get("type") or "").strip()

            if ptype in ("call_init", "call_status"):
                data = payload.get("data") or {}
                if not isinstance(data, dict):
                    continue
                status = (data.get("status") or "").strip()
                reason = (data.get("reason") or "").strip()

                hosp = sid_to_hosp.get(sid)
                if hosp:
                    cs = st.session_state.call_results.setdefault(hosp, {})
                    if status and cs.get("server_status") != status:
                        cs["server_status"] = status
                        changed = True
                    if reason and cs.get("server_reason") != reason:
                        cs["server_reason"] = reason
                        changed = True
                    cs["updated_at"] = datetime.now().isoformat(timespec="seconds")

                    if status in terminal:
                        st.session_state.calling_in_progress.discard(hosp)
                        changed = True

                if status in terminal:
                    try:
                        changed = _purge_pending_questions_for_sid(sid, status) or changed
                    except Exception:
                        pass
                    try:
                        listener.stop()
                    except Exception:
                        pass
                    st.session_state.call_sse_listeners.pop(sid, None)
                    changed = True
                    break
                continue

            if ptype == "human_question":
                hosp = sid_to_hosp.get(sid) or ""
                d = payload.get("data") if isinstance(payload.get("data"), dict) else {}

                qid = payload.get("question_id") or payload.get("qid") or d.get("question_id") or d.get("qid") or str(uuid.uuid4())
                question_txt = (payload.get("question") or payload.get("q") or d.get("question") or d.get("q") or "")
                why_needed = (payload.get("why_needed") or payload.get("why") or d.get("why_needed") or d.get("why") or "")

                if not _dedup_pending(qid, sid):
                    st.session_state.pending_hospital_questions.append({
                        "session_id": sid,
                        "hospital": hosp,
                        "question_id": qid,
                        "question": question_txt,
                        "why_needed": why_needed,
                        "ts": payload.get("timestamp") or time.time(),
                        "answered": False,
                        "answer": "",
                    })
                    changed = True

                if hosp:
                    cs = st.session_state.call_results.setdefault(hosp, {})
                    cs["pending_question"] = question_txt
                    cs["pending_question_id"] = qid
                    cs["updated_at"] = datetime.now().isoformat(timespec="seconds")
                    changed = True
                continue

            if ptype == "human_answer_ack":
                d = payload.get("data") if isinstance(payload.get("data"), dict) else {}
                qid = payload.get("question_id") or payload.get("qid") or d.get("question_id") or d.get("qid") or ""
                ans = payload.get("answer") or d.get("answer") or ""
                if qid:
                    for q in st.session_state.pending_hospital_questions:
                        if q.get("question_id") == qid and q.get("session_id") == sid:
                            q["answered"] = True
                            q["answer"] = ans
                            changed = True
                            break
                continue

    return changed

def tick_calls_state():
    """한 번의 rerun에서 통화 관련 상태 갱신"""
    changed = process_bulk_futures()
    changed = drain_call_sse_events() or changed
    started = start_bulk_calls_up_to_parallel()
    return changed or started

def _pump_call_state_if_needed():
    active_calls = bool(
        st.session_state.calling_in_progress
        or st.session_state.bulk_running
        or (hasattr(st.session_state, "bulk_futures") and len(st.session_state.bulk_futures) > 0)
        or (hasattr(st.session_state, "call_sse_listeners") and len(st.session_state.call_sse_listeners) > 0)
    )
    if active_calls:
        try:
            tick_calls_state()
        except Exception as _e:
            logger.error(f"[CALL PUMP 오류] {_e}")

@st.fragment(run_every=1.5)
def _call_state_pump_fragment():
    _pump_call_state_if_needed()

_call_state_pump_fragment()


def ui_sync_to_fastapi_if_changed():
    UI_SYNC_KEYS = [
        "cc", "symptoms", "mechanism", "mental_status", "onset_time",
        "past_history", "extra_request", "gender", "age", "guardian"
    ]
    UI_VITAL_KEYS = [
        "systolic_bp", "diastolic_bp", "pulse_rate", "resp_rate",
        "body_temp", "blood_glucose", "spo2"
    ]
    
    session_id = st.session_state.get("dg_session_id")
    if not session_id:
        return

    fastapi_url = FASTAPI_SERVER_URL.rstrip("/")
    url = f"{fastapi_url}/stt/ui_sync/{session_id}"

    pd = st.session_state.get("patient_data", {}) or {}
    curr = {k: (pd.get(k) if pd.get(k) is not None else "") for k in UI_SYNC_KEYS}
    curr_vitals = (pd.get("vitals") if isinstance(pd.get("vitals"), dict) else {}) or {}
    curr_vitals = {k: curr_vitals.get(k) for k in UI_VITAL_KEYS}

    last = st.session_state.get("last_synced_patient_data") or {}
    last_vitals = (last.get("vitals") if isinstance(last.get("vitals"), dict) else {}) or {}

    if not last:
        st.session_state.last_synced_patient_data = copy.deepcopy(pd)
        return

    set_map = {}
    clear = []

    for k in UI_SYNC_KEYS:
        cur = curr.get(k, "")
        prev = last.get(k, "")

        if isinstance(cur, str):
            cur_n = cur.strip()
        else:
            cur_n = cur

        if isinstance(prev, str):
            prev_n = prev.strip()
        else:
            prev_n = prev

        if cur_n != prev_n:
            if cur_n in ("", None):
                if prev_n not in ("", None):
                    clear.append(k)
            else:
                set_map[k] = cur_n

    vitals_set = {}
    for k in UI_VITAL_KEYS:
        cur = curr_vitals.get(k, None)
        prev = last_vitals.get(k, None)

        if isinstance(cur, str):
            cur_n = cur.strip()
            cur_n = None if cur_n == "" else cur_n
        else:
            cur_n = cur

        if isinstance(prev, str):
            prev_n = prev.strip()
            prev_n = None if prev_n == "" else prev_n
        else:
            prev_n = prev

        if cur_n != prev_n:
            if cur_n is None:
                if prev_n is not None:
                    clear.append(f"vitals.{k}")
            else:
                vitals_set[k] = cur_n

    if vitals_set:
        set_map["vitals"] = vitals_set

    if not set_map and not clear:
        return

    st.session_state.last_ui_sync_ts = time.time()

    # 1. 서버 응답을 기다리지 않고, 화면(UI) 상태를 즉시 저장 처리 (화면 멈춤 방지)
    st.session_state.last_synced_patient_data = copy.deepcopy(pd)
    logger.debug(f"[UI→서버 동기화 시도 (백그라운드)] set={list(set_map.keys())}, clear={clear}")

    # 2. 백그라운드 스레드에서 돌아갈 짧은 전송 함수 정의
    def _send_sync():
        try:
            # 타임아웃을 1.5초로 줄여서 스레드 점유 최소화
            resp = requests.post(url, json={"set": set_map, "clear": clear}, timeout=1.5)
            if resp.status_code != 200:
                logger.error(f"[UI→서버 동기화 실패] {resp.status_code}: {resp.text}")
        except Exception as e:
            # 실패하더라도 다음 UI 갱신 주기에 다시 시도하므로 무시해도 안전합니다.
            logger.error(f"[UI→서버 동기화 오류] {e}")

    # 3. 미리 만들어둔 스레드풀(ThreadPoolExecutor)에 작업을 던지고 UI 스레드는 바로 다음 줄로 넘어감
    executor = get_http_executor()
    executor.submit(_send_sync)

# ==================== 메인 화면 UI ====================
top_left, top_right = st.columns([3.2, 1], gap="small")
with top_left:
    col1, col2 = st.columns([6, 1], vertical_alignment="bottom")
    
    with st.sidebar:
        loc = get_geolocation()

    if loc:
        st.session_state['lat'] = loc['coords']['latitude']
        st.session_state['lon'] = loc['coords']['longitude']
        address = utils.get_address_from_tmap(
            st.session_state['lat'], 
            st.session_state['lon'], 
            TMAP_API_KEY
        )
        st.session_state['address'] = address if address else None
        if st.session_state['address']:
            location_text = f">> 현위치: {st.session_state['address']}"
            status_color = "#28a745"
        elif st.session_state['lat'] is not None:
            location_text = f">> 현위치: 위도 {st.session_state['lat']:.4f}, 경도 {st.session_state['lon']:.4f}"
            status_color = "#ffc107"
        else:
            location_text = ">> [경고] 위치 권한이 필요합니다"
            status_color = "#dc3545"
    else:
        st.session_state['address'] = None
        location_text = ">> [경고] 위치 권한이 필요합니다"
        status_color = "#dc3545"

    with col1:
        st.markdown(
            f"""
            <div class="location-box">
                <div style="display:flex; align-items:flex-end; gap:10px; margin-bottom: 0px; padding-bottom: 10px;" >
                    <div style="font-size:25px; font-weight:700; line-height:1.2;">
                        환자 정보 입력
                    </div>
                    <div style="font-size:14px; color:{status_color}; line-height:1.2; padding-bottom:3px; white-space:nowrap;">
                        {location_text}
                    </div>
                </div>
            </div>
            """,
            unsafe_allow_html=True
        )

    with col2:
        if st.button("◉ㅤ현위치 갱신", width="stretch"):
            st.rerun()

    with st.container(border=False):
        mic_button, text_box = st.columns([2, 8.75], gap="small", vertical_alignment="center")
        with mic_button:
            if not OPENAI_API_KEY:
                st.warning(" OpenAI API Key가 필요합니다.")
            else:
                button_label = "🛑 중지" if st.session_state.is_recording else " 음성으로 입력"
                button_type = "secondary" if st.session_state.is_recording else "primary"
                
                st.button(
                    button_label,
                    key="recording_toggle",
                    type=button_type,
                    width='stretch',
                    on_click=toggle_recording
                )
        with text_box:
            hitl_busy = bool(st.session_state.get("hitl_is_recording"))

            if hitl_busy:
                st.caption(" 병원 추가 질문 답변 음성 인식 중: 환자정보 음성 입력은 일시 중지됩니다")
            else:
                if st.session_state.is_recording:
                    hitl_busy = bool(st.session_state.get("hitl_is_recording", False))

                    if (not hitl_busy) and st.session_state.is_recording:
                        transcript = deepgram_live_transcriber(
                            is_recording=True
                        )
                        if transcript and isinstance(transcript, str):
                            st.session_state.last_transcript = transcript
                            logger.debug(f"[전사 완료] {transcript[:50]}...")
                    else:
                        transcript = None

def _stt_sse_tick_and_apply():
    """녹음 중 SSE로 들어오는 추출 결과 반영"""
    if st.session_state.is_recording and st.session_state.sse_listener:
        st.session_state.sse_listener.last_seen = time.time()  # 생존 신고 갱신
        latest_data = st.session_state.sse_listener.get_latest()
        if latest_data:
            evt_type = latest_data.get("type", "")
            ts = float(latest_data.get("timestamp") or 0.0)

            if evt_type in ("extraction_complete", "init"):
                if ts and ts <= float(st.session_state.last_ui_sync_ts or 0.0):
                    return

                extracted = latest_data.get("data") or latest_data.get("extracted_data")
                if extracted and extracted != st.session_state.last_applied_data:
                    if apply_extracted_to_state(extracted):
                        st.session_state.last_applied_data = copy.deepcopy(extracted)

    if (not st.session_state.data_started) and detect_data_started():
        st.session_state.data_started = True

# 환자정보입력 UI
with st.container():
    main_left, main_right = st.columns([3.2, 1], gap="small")
    with main_left:
        @st.fragment(run_every=1.0)
        def _render_patient_panel():
            _stt_sse_tick_and_apply()

            with st.container(border=True):
                hdr_sym, hdr_vital, hdr_basic = st.columns([4, 4, 3], gap="small")
                with hdr_sym:
                    st.markdown(
                        """<div style=\"font-size:25px; font-weight:700; margin-bottom:3px;\">증상 정보</div>""",
                        unsafe_allow_html=True
                    )
                with hdr_vital:
                    st.markdown(
                        """<div style=\"font-size:25px; font-weight:700; margin-bottom:3px;\">활력 징후</div>""",
                        unsafe_allow_html=True
                    )
                with hdr_basic:
                    st.markdown(
                        """<div style=\"font-size:25px; font-weight:700; margin-bottom:3px;\">기본 정보</div>""",
                        unsafe_allow_html=True
                    )

                st.session_state.ui_vital_warnings = []

                def _push_ui_warn(name: str, val):
                    msg = warn_outside_messages(name, val)
                    if msg:
                        st.session_state.ui_vital_warnings.append(msg)

                def _mark_use(flag_key: str):
                    st.session_state[flag_key] = True

                vitals_temp = {}

                age_options = ["10세 미만","10대","20대","30대","40대","50대","60대","70대","80대","90대","100세 이상"]
                guardian_options = ["O (동행)", "X (미동행)"]

                # Row 1: CC | BP | Gender
                r1_sym, r1_vital, r1_basic = st.columns([4, 4, 3], gap="small")

                with r1_sym:
                    cc_value = st.session_state.get("cc_manual", "").strip()
                    show_cc_required = st.session_state.data_started and not cc_value
                    border_css = "1px solid #ff4b4b" if show_cc_required else "1px solid rgba(255,255,255,0.15)"
                    shadow_css = "0 0 0 2px rgba(255,75,75,0.20)" if show_cc_required else "none"
                    visibility = "visible" if show_cc_required else "hidden"

                    st.markdown(f"""
                    <div class=\"cc-label-row\">
                        <div style=\"font-size:14px;\">주호소 (CC)<span style=\"color:red;\"> *</span></div>
                        <span class=\"cc-warn\" style=\"visibility:{visibility};\">주호소 입력은 필수입니다.</span>
                    </div>
                    <style>
                    div[data-testid=\"stTextInput\"]:has(input[aria-label=\"cc_manual_input\"]) {{
                        margin-bottom:0rem !important;
                        border:{border_css} !important;
                        border-radius:9px !important;
                        padding:0px !important;
                        box-shadow:{shadow_css} !important;
                        background:transparent !important;
                    }}
                    </style>
                    """, unsafe_allow_html=True)

                    st.session_state.patient_data["cc"] = st.text_input(
                        label="cc_manual_input",
                        value=st.session_state.get("cc_manual", ""),
                        key="cc_manual",
                        placeholder="예) 복통, 흉통, 호흡곤란 등",
                        label_visibility="collapsed"
                    )

                with r1_vital:
                    bp_row = st.columns([2, 2], vertical_alignment="center")
                    with bp_row[0]:
                        systolic = st.number_input(
                            "혈압(수축)",
                            value=int(st.session_state.get("systolic_manual", 120)),
                            step=1,
                            key="systolic_manual",
                            on_change=_mark_use,
                            args=("use_bp",),
                        )
                    with bp_row[1]:
                        diastolic = st.number_input(
                            "혈압(이완)",
                            value=int(st.session_state.get("diastolic_manual", 80)),
                            step=1,
                            key="diastolic_manual",
                            on_change=_mark_use,
                            args=("use_bp",),
                        )

                    if st.session_state.get("use_bp", False):
                        vitals_temp["systolic_manual"] = systolic
                        vitals_temp["diastolic_manual"] = diastolic
                        _push_ui_warn("systolic_bp", systolic)
                        _push_ui_warn("diastolic_bp", diastolic)
                    else:
                        vitals_temp.pop("systolic_manual", None)
                        vitals_temp.pop("diastolic_manual", None)

                with r1_basic:
                    st.radio(
                        "성별",
                        ["남", "여"],
                        horizontal=True,
                        key="gender_radio",
                        on_change=_mark_touched,
                        args=("gender_touched",),
                    )

                # Row 2: Symptoms | Pulse/Resp | Age
                r2_sym, r2_vital, r2_basic = st.columns([4, 4, 3], gap="small")

                with r2_sym:
                    st.session_state.patient_data["symptoms"] = st.text_input(
                        "동반 증상",
                        value=st.session_state.get('sym_manual', ''),
                        key="sym_manual",
                        placeholder="예) 구토, 어지러움, 발열 등",
                    )

                with r2_vital:
                    row = st.columns([1, 1], gap="small")
                    with row[0]:
                        pulse_val = st.number_input(
                            "맥박",
                            value=int(st.session_state.get("pulse_manual", 70)),
                            step=1,
                            key="pulse_manual",
                            on_change=_mark_use,
                            args=("use_pulse",),
                        )
                    with row[1]:
                        resp_val = st.number_input(
                            "호흡",
                            value=int(st.session_state.get("resp_manual", 16)),
                            step=1,
                            key="resp_manual",
                            on_change=_mark_use,
                            args=("use_resp",),
                        )

                    if st.session_state.get("use_pulse", False):
                        vitals_temp["pulse_manual"] = pulse_val
                        _push_ui_warn("pulse_rate", pulse_val)
                    else:
                        vitals_temp.pop("pulse_manual", None)

                    if st.session_state.get("use_resp", False):
                        vitals_temp["resp_manual"] = resp_val
                        _push_ui_warn("resp_rate", resp_val)
                    else:
                        vitals_temp.pop("resp_manual", None)

                with r2_basic:
                    st.selectbox(
                        "나이대",
                        age_options,
                        key="age_select",
                        on_change=_mark_touched,
                        args=("age_touched",),
                    )

                # Row 3: Mechanism | Temp/Glucose | Guardian
                r3_sym, r3_vital, r3_basic = st.columns([4, 4, 3], gap="small")

                with r3_sym:
                    st.session_state.patient_data["mechanism"] = st.text_input(
                        "손상 기전",
                        value=st.session_state.get('mech_manual', ''),
                        key="mech_manual",
                        placeholder="예) 낙상, 교통사고, 스포츠 손상 등",
                    )

                with r3_vital:
                    row1 = st.columns([1, 1], gap="small")
                    with row1[0]:
                        temp_val = st.number_input(
                            "체온 (°C)",
                            value=float(st.session_state.get("temp_manual", 36.5)),
                            step=0.1,
                            format="%0.1f",
                            key="temp_manual",
                            on_change=_mark_use,
                            args=("use_temp",),
                        )
                        temp_val = round(float(temp_val), 1)
                    with row1[1]:
                        glucose_val = st.number_input(
                            "혈당 (mg/dL)",
                            value=int(st.session_state.get("glucose_manual", 100)),
                            step=1,
                            key="glucose_manual",
                            on_change=_mark_use,
                            args=("use_glucose",),
                        )

                    if st.session_state.get("use_temp", False):
                        vitals_temp["body_temp"] = temp_val
                        _push_ui_warn("body_temp", temp_val)
                    else:
                        vitals_temp.pop("body_temp", None)

                    if st.session_state.get("use_glucose", False):
                        vitals_temp["glucose_manual"] = glucose_val
                        _push_ui_warn("blood_glucose", glucose_val)
                    else:
                        vitals_temp.pop("glucose_manual", None)

                with r3_basic:
                    st.radio(
                        "보호자 동행",
                        guardian_options,
                        index=1,
                        horizontal=True,
                        key="guardian_radio",
                        on_change=_mark_touched,
                        args=("guardian_touched",),
                    )

                # Row 4: Mental | SpO2 | Extra request
                r4_sym, r4_vital, r4_basic = st.columns([4, 4, 3], gap="small")

                with r4_sym:
                    st.session_state.patient_data["mental_status"] = st.text_input(
                        "의식 상태",
                        value=st.session_state.get('ment_manual', ''),
                        key="ment_manual",
                        placeholder="예) 명료/혼미/무반응 등",
                    )

                with r4_vital:
                    spo2_val = st.number_input(
                        "SpO₂ (%)",
                        value=int(st.session_state.get("spo2_manual", 98)),
                        step=1,
                        key="spo2_manual",
                        on_change=_mark_use,
                        args=("use_spo2",),
                    )

                    if st.session_state.get("use_spo2", False):
                        vitals_temp["spo2"] = spo2_val
                        _push_ui_warn("spo2", spo2_val)
                    else:
                        vitals_temp.pop("spo2", None)

                with r4_basic:
                    st.markdown(
                        """<div style=\"font-size:25px; font-weight:700; margin-top:30px; margin-bottom:1px;\">추가 요청</div>""",
                        unsafe_allow_html=True
                    )

                # Row 5: Onset | Clear button | Extra request input
                r5_sym, r5_vital, r5_basic = st.columns([4, 4, 3], gap="small")
                
                with r5_sym:
                    st.session_state.patient_data["onset_time"] = st.text_input(
                        "발병 시각",
                        value=st.session_state.get('onset_manual', ''),
                        key="onset_manual",
                        placeholder="예) 30분 전, 오늘 14:10경 등",
                    )
                    
                with r5_vital:
                    def reset_vitals_callback():
                        flags = ["use_bp", "use_pulse", "use_resp", "use_temp", "use_glucose", "use_spo2"]
                        for flag in flags:
                            st.session_state[flag] = False

                        defaults = {
                            "systolic_manual": 120,
                            "diastolic_manual": 80,
                            "pulse_manual": 70,
                            "resp_manual": 16,
                            "temp_manual": 36.5,
                            "glucose_manual": 100,
                            "spo2_manual": 98
                        }
                        for key, val in defaults.items():
                            st.session_state[key] = val

                        st.session_state["ui_vital_warnings"] = []
                        st.session_state["voice_vital_warnings"] = []
                        if "patient_data" in st.session_state and isinstance(st.session_state.patient_data, dict):
                            st.session_state.patient_data.pop("vitals", None)

                    st.markdown("<div style='height: 20px;'></div>", unsafe_allow_html=True)
                    if st.button(
                        "활력징후 전체 삭제",
                        key="clear_all_vitals",
                        width='stretch',
                        on_click=reset_vitals_callback
                    ):
                        st.toast("활력징후 입력값을 초기화했습니다.")
                        
                with r5_basic:
                    st.session_state.patient_data["extra_request"] = st.text_input(
                        "환자 정보 외 요청 사항",
                        value=st.session_state.patient_data.get("extra_request", ""),
                        key="extra_request_main",
                        placeholder="예) 보호자 연락 필요, 격리실 요청 등"
                    )

                # Row 6: Past history | Warnings | (space)
                r6_sym, r6_vital, r6_basic = st.columns([4, 4, 3], gap="small")

                with r6_sym:
                    st.session_state.patient_data["past_history"] = st.text_input(
                        "과거력",
                        value=st.session_state.get("past_history_manual", ""),
                        key="past_history_manual",
                        placeholder="예) 고혈압, 당뇨, 심근경색, 항응고제 복용 등",
                    )

                with r6_vital:
                    if st.session_state.get("voice_vital_warnings"):
                        for msg in st.session_state.voice_vital_warnings[-2:]:
                            st.warning(msg)

                    if st.session_state.get("ui_vital_warnings"):
                        uniq = []
                        seen = set()
                        for m in st.session_state.ui_vital_warnings:
                            if m not in seen:
                                uniq.append(m)
                                seen.add(m)
                        for msg in uniq[-3:]:
                            st.warning(msg)

                with r6_basic:
                    st.empty()
        _render_patient_panel()

    with main_right:
        UI_SYNC_KEYS = [
            "cc", "symptoms", "mechanism", "mental_status", "onset_time",
            "past_history", "extra_request", "gender", "age", "guardian"
        ]
        UI_VITAL_KEYS = [
            "systolic_bp", "diastolic_bp", "pulse_rate", "resp_rate",
            "body_temp", "blood_glucose", "spo2"
        ]

        @st.fragment(run_every=2.0)
        def _render_summary_panel():
            ui_sync_to_fastapi_if_changed()
            commit_widgets_to_patient_data()

            with st.expander("입력 정보 확인", expanded=True):
                p = st.session_state.patient_data
                summary = []

                text_fields = [
                    ("cc", "주호소"),
                    ("symptoms", "동반 증상"),
                    ("mechanism", "손상 기전"),
                    ("mental_status", "의식 상태"),
                    ("onset_time", "발병 시각"),
                    ("past_history", "과거력"),
                ]

                for key, label in text_fields:
                    if p.get(key):
                        summary.append((label, p[key]))

                if p.get("vitals"):
                    vitals = p["vitals"]
                    vitals_str = []

                    if vitals.get("systolic_bp") and vitals.get("diastolic_bp"):
                        vitals_str.append(f"혈압 {vitals['systolic_bp']}/{vitals['diastolic_bp']} mmHg")

                    if vitals.get("pulse_rate"):
                        vitals_str.append(f"맥박 {vitals['pulse_rate']} bpm")

                    if vitals.get("resp_rate"):
                        vitals_str.append(f"호흡 {vitals['resp_rate']}/min")

                    if vitals.get("body_temp"):
                        vitals_str.append(f"체온 {vitals['body_temp']}°C")

                    if vitals.get("spo2"):
                        vitals_str.append(f"SpO₂ {vitals['spo2']}%")

                    if vitals.get("blood_glucose"):
                        vitals_str.append(f"혈당 {vitals['blood_glucose']} mg/dL")

                    if vitals_str:
                        summary.append(("활력 징후", ", ".join(vitals_str)))

                basic_info_parts = []
                if p.get("gender"):
                    basic_info_parts.append(p["gender"])
                if p.get("age"):
                    basic_info_parts.append(p["age"])

                guardian = p.get("guardian")
                if guardian:
                    guardian_display = str(guardian).startswith("O")
                    basic_info_parts.append("보호자 동행" if guardian_display else "보호자 미동행")

                if basic_info_parts:
                    summary.append(("기본 정보", " / ".join(basic_info_parts)))

                if p.get("extra_request"):
                    summary.append(("추가 요청", p["extra_request"]))

                if summary:
                    df_summary = pd.DataFrame(summary, columns=["항목", "내용"])
                    st.dataframe(
                        df_summary,
                        width='stretch',
                        hide_index=True
                    )
                else:
                    st.info("아직 저장된 정보가 없습니다.")

            pending = [q for q in (st.session_state.get("pending_hospital_questions") or [])
                       if isinstance(q, dict) and not q.get("answered")]

            with st.expander(f" 병원 추가 질문 ({len(pending)})", expanded=bool(pending)):
                if not pending:
                    st.caption("(대기 중인 병원 질문 없음)")
                else:
                    pending_sorted = sorted(pending, key=lambda x: x.get("ts", 0))
                    
                    # 표시할 질문 개수(최대 5개)만큼 "질문 1", "질문 2" 탭 이름 생성
                    tab_titles = [f"질문 {i+1}" for i in range(len(pending_sorted[:5]))]
                    tabs = st.tabs(tab_titles)
                    
                    # zip을 이용해 탭과 질문 데이터를 하나씩 짝지어서 반복
                    for idx, (tab, q) in enumerate(zip(tabs, pending_sorted[:5])):
                        with tab: 
                            hosp = q.get("hospital") or "(병원)"
                            qid = (q.get("question_id") or q.get("qid") or "").strip()
                            if not qid:
                                qid = f"idx_{idx}_{int(q.get('ts', 0) or 0)}"
                            st.markdown(f"**{hosp}**")
                            _qt = (q.get('question') or '').strip()
                            st.markdown(f"Q. {_qt if _qt else '(질문 텍스트 없음)'}")
                            if q.get("why_needed"):
                                st.caption(f"왜 필요한가: {q.get('why_needed')}")

                            input_key = f"hitl_answer_{qid}"
                            is_active = (st.session_state.get("hitl_active_qid") == qid)

                            bcol, scol = st.columns([3, 6], gap="small", vertical_alignment="center")
                            with bcol:
                                if is_active and st.session_state.get("hitl_is_recording"):
                                    if st.button("🛑 중지", key=f"hitl_stop_{qid}", width='stretch'):
                                        stop_hitl_recording()
                                else:
                                    if st.button(" 답변 음성", key=f"hitl_start_{qid}", width='stretch'):
                                        start_hitl_recording(qid, q.get("session_id", ""))

                            with scol:
                                if is_active:
                                    dg_sid = (st.session_state.get("hitl_dg_session_map") or {}).get(qid)
                                    if dg_sid:
                                        try:
                                            with _swap_session_state("dg_session_id", dg_sid):
                                                t_hitl = deepgram_live_transcriber(
                                                    is_recording=bool(st.session_state.get("hitl_is_recording"))
                                                )
                                        except Exception as e:
                                            t_hitl = ""
                                            st.error(f"Deepgram 컴포넌트 오류: {e}")

                                        preview_text = ''
                                        try:
                                            listener = st.session_state.get('hitl_sse_listener')
                                            if listener and st.session_state.get('hitl_sse_session_id') == dg_sid:
                                                events = listener.drain()
                                                latest = None
                                                for ev in events:
                                                    if isinstance(ev, dict) and ev.get('type') == 'hitl_transcript':
                                                        latest = ev
                                                if latest:
                                                    final_text = (latest.get('final_text') or '').strip()
                                                    part = (latest.get('text') or '').strip()
                                                    is_final = bool(latest.get('is_final'))
                                                    preview_text = (final_text + (((' ' + part) if (part and not is_final) else ''))).strip()
                                        except Exception as e:
                                            st.caption(f"[DBG] HITL SSE drain error: {e}")

                                        if not preview_text and dg_sid:
                                            try:
                                                base = FASTAPI_SERVER_URL.rstrip('/')
                                                r = requests.get(f"{base}/stt/state", params={'session_id': dg_sid}, timeout=0.35)
                                                if r.ok:
                                                    s = r.json() or {}
                                                    ft = (s.get('final_text') or '').strip()
                                                    tr = ''
                                                    if isinstance(s.get('transcripts'), list) and s['transcripts']:
                                                        tr = (s['transcripts'][0] or '').strip()
                                                    preview_text = (ft or tr).strip()
                                            except Exception as e:
                                                st.caption(f"[DBG] HITL poll fallback error: {e}")

                                        if preview_text:
                                            last_map = st.session_state.get('hitl_last_transcript_map') or {}
                                            last = last_map.get(qid, '')
                                            if preview_text != last:
                                                last_map[qid] = preview_text
                                                st.session_state.hitl_last_transcript_map = last_map

                                                if st.session_state.get('hitl_is_recording') or not (st.session_state.get(input_key) or '').strip():
                                                    st.session_state[input_key] = preview_text

                            st.text_input("답변", key=input_key, placeholder="예) 두통은 없습니다 / 확인 불가 등")
                            if st.button("답변 전송", key=f"hitl_send_{qid}", width='stretch'):
                                ans = (st.session_state.get(input_key) or "").strip()
                                if not ans:
                                    st.warning("답변을 입력해주세요.")
                                else:
                                    res = submit_human_answer_to_server(q.get("session_id", ""), qid, ans)
                                    if res.get("ok"):
                                        q["answered"] = True
                                        q["answer"] = ans

                                        if st.session_state.get("hitl_active_qid") == qid:
                                            stop_hitl_recording()
                                            stop_hitl_sse_listener()

                                            st.success("전송 완료")
                                        else:
                                            st.error(f"전송 실패: {res.get('error','unknown')}")

                    if len(pending) > 5:
                        st.caption(f"(표시는 5개까지. 현재 대기: {len(pending)}개)")
        
        render_container = st.container()
        with render_container:
            _render_summary_panel()
        render_container.float("""top: 2.8rem; right: 1rem; width: 380px; z-index: 9999;""")

# 병원 검색 및 통화 UI 
        summary_container = st.container()
        with summary_container:
            st.markdown("#### 병원 탐색")
            
            search_mode = st.radio("탐색 기준", ["가까운 N개", "반경 M km"], horizontal=True)
            
            if search_mode == "가까운 N개":
                n_hospitals = st.slider("병원 수", 5, 50, 15)
            else:
                radius_km = st.slider("반경 (km)", 1, 10, 5)
                
        
            search_btn = st.button("갈 수 있는 병원 전체 탐색", type="primary", width='stretch')
        summary_container.float("position: fixed; bottom: 5rem; right: 1rem; width: 380px; z-index: 9999;")


st.write("")
st.write("")
st.write("")
st.markdown('<div id="analysis_result"></div>', unsafe_allow_html=True)

bottom_left, bottom_right = st.columns([3.2, 1], gap="small")
with bottom_left:
    if search_btn:
        if not st.session_state.patient_data.get('cc'):
            st.error("주호소(CC)가 입력되지 않았습니다. 상단 '환자 정보 입력'에서 환자 증상을 입력해주세요.")
        elif st.session_state.get('lat') is None or st.session_state.get('lon') is None:
            st.error("현재 위치를 찾을 수 없습니다. 사이드바에서 위치 권한을 확인하거나 '현위치 갱신'을 눌러주세요.")
        else:
            js_code = """
                <script>
                    var element = window.parent.document.getElementById("analysis_result");
                    if (element) {
                        element.scrollIntoView({behavior: "smooth", block: "start"});
                    }
                </script>
            """
            components.html(js_code, height=0)
            st.session_state.analysis_done = False
            CURRENT_LAT = st.session_state.get('lat')
            CURRENT_LON = st.session_state.get('lon')

            with st.spinner("전체 병원 데이터 스캔 및 AI 정밀 분석 중..."):
                all_hospitals = load_hospital_list()
                medi_data = load_mediboard_data()
                
                for h in all_hospitals:
                    try:
                        lat, lon = float(h.get('wgs84Lat')), float(h.get('wgs84Lon'))
                        h['straight_dist'] = utils.calculate_straight_distance(
                            CURRENT_LAT, CURRENT_LON, lat, lon
                        )
                    except: 
                        h['straight_dist'] = 9999
                
                all_hospitals.sort(key=lambda x: x['straight_dist'])
                
                if search_mode == "가까운 N개":
                    target_batch = all_hospitals[:n_hospitals]
                else:
                    target_batch = [h for h in all_hospitals if h['straight_dist'] <= radius_km]
                    
                patient_info_parts = []
                patient_info_parts.append(f"{st.session_state.patient_data['age']} {st.session_state.patient_data['gender']}")
                
                if st.session_state.patient_data.get('cc'):
                    patient_info_parts.append(f"주호소: {st.session_state.patient_data['cc']}")
                
                if st.session_state.patient_data.get('symptoms'):
                    patient_info_parts.append(f"동반증상: {st.session_state.patient_data['symptoms']}")
                
                if st.session_state.patient_data.get('mechanism'):
                    patient_info_parts.append(f"손상기전: {st.session_state.patient_data['mechanism']}")
                
                if st.session_state.patient_data.get('mental_status'):
                    patient_info_parts.append(f"의식상태: {st.session_state.patient_data['mental_status']}")

                if st.session_state.patient_data.get('extra_request'):
                    patient_info_parts.append(f"추가요청: {st.session_state.patient_data['extra_request']}")
                
                if st.session_state.patient_data.get('vitals'):
                    vitals = st.session_state.patient_data['vitals']
                    vitals_str = []
                    if 'systolic_bp' in vitals and 'diastolic_bp' in vitals:
                        vitals_str.append(f"혈압 {vitals['systolic_bp']}/{vitals['diastolic_bp']} mmHg")
                    if 'pulse_rate' in vitals:
                        vitals_str.append(f"맥박 {vitals['pulse_rate']} BPM")
                    if 'resp_rate' in vitals:
                        vitals_str.append(f"호흡 {vitals['resp_rate']} 회/분")
                    if 'body_temp' in vitals:
                        vitals_str.append(f"체온 {vitals['body_temp']} °C")
                    if 'spo2' in vitals:
                        vitals_str.append(f"산소포화도 {vitals['spo2']}%")
                    
                    if vitals_str:
                        patient_info_parts.append(f"활력징후: {', '.join(vitals_str)}")
                
                patient_info = ", ".join(patient_info_parts)
                
                target_names = set(h.get('dutyName') for h in target_batch if h.get('dutyName'))
                
                filtered_medi_data = []
                
                for medi_item in medi_data:
                    medi_name = medi_item.get('emergencyRoomName', '')
                    
                    for target_name in target_names:
                        if medi_name == target_name or medi_name in target_name or target_name in medi_name:
                            has_message = (
                                medi_item.get('erMessages') or 
                                medi_item.get('unavailableMessages')
                            )
                            if has_message:
                                filtered_medi_data.append(medi_item)
                            break
                
                if filtered_medi_data:
                    llm_unavailable = utils.analyze_with_retry(
                        client, 
                        patient_info, 
                        filtered_medi_data,
                        model_name='gpt-4o'
                    )
                else:
                    llm_unavailable = []
                
                reject_reason_map = {
                    item['hospital']: item['reason'] 
                    for item in llm_unavailable 
                    if item.get('decision') == 'cannot_visit'
                }
                
                avail = []
                unavail = []
                
                for h in target_batch:
                    name = h.get('dutyName')
                    if name in reject_reason_map:
                        h['reason_for_reject'] = reject_reason_map[name]
                        unavail.append(h)
                    else:
                        avail.append(h)
                
                st.session_state.available_hospitals = avail
                st.session_state.unavailable_hospitals = unavail
                st.session_state.analysis_done = True
        
    if st.session_state.analysis_done:
        js_code = """
            <script>
                var element = window.parent.document.getElementById("analysis_result");
                if (element) {
                    element.scrollIntoView({behavior: "smooth", block: "start"});
                }
            </script>
        """
        components.html(js_code, height=0)
        st.success(f"✅ 분석 완료! 진료 가능: {len(st.session_state.available_hospitals)}곳, 불가: {len(st.session_state.unavailable_hospitals)}곳")
        
        tab1, tab2 = st.tabs([
            f"✅ 진료 가능 예측 ({len(st.session_state.available_hospitals)}곳)",
            f"🚫 진료 불가 예측 ({len(st.session_state.unavailable_hospitals)}곳)"
        ])
        
        with tab1:
            if st.session_state.available_hospitals:
                with st.container():
                    st.markdown("###  일괄 전화 연결 설정")
                    
                    col_opt1, col_opt2, col_btn = st.columns([2, 2, 1])
                    
                    with col_opt1:
                        call_mode = st.radio("전화 범위 기준", ["가까운 순서대로 N곳", "반경 N km 이내"], horizontal=True)

                    target_call_list = []

                    with col_opt2:
                        if call_mode == "가까운 순서대로 N곳":
                            max_n = max(1, min(len(st.session_state.available_hospitals), 20))
                            default_n = int(st.session_state.bulk_max_parallel)
                            default_n = min(max(1, default_n), max_n)

                            bulk_n = st.number_input(
                                "일괄 통화 병원 수 (동시 발신 수)",
                                min_value=1,
                                max_value=max_n,
                                value=default_n,
                                step=1
                            )

                            st.session_state.bulk_max_parallel = int(bulk_n)
                            target_call_list = st.session_state.available_hospitals[: int(bulk_n)]
                        
                        else:
                            radius = st.number_input("몇 km 반경까지 걸까요?", 1, 20, 5)
                            candidates = [h for h in st.session_state.available_hospitals if h.get('straight_dist', 0) <= radius]
                            safe_limit = 20
                            target_call_list = candidates[:safe_limit]

                    with col_btn:
                        st.write("")
                        st.write("")
                        bulk_call_btn = st.button(f"📞 {len(target_call_list)}곳 일괄 통화 시작", type="primary", width='stretch')
                    
                    if bulk_call_btn:
                        if not target_call_list:
                            st.warning("설정된 범위 내에 진료 가능한 병원이 없습니다.")
                        else:
                            st.session_state.bulk_queue = target_call_list
                            st.session_state.bulk_idx = 0
                            st.session_state.bulk_running = True
                            st.session_state.bulk_last_call_ts = 0.0
                            st.session_state.bulk_done_shown = False
                            st.session_state.bulk_hospital_names = set(
                                h.get('dutyName') for h in target_call_list if h.get('dutyName')
                            )

                            for h in target_call_list:
                                nm = h.get('dutyName')
                                if not nm:
                                    continue
                                st.session_state.call_results[nm] = {
                                    "ui_status": "queued",
                                    "ui_reason": "",
                                    "server_status": "",
                                    "server_reason": "",
                                    "time": datetime.now().strftime("%H:%M:%S"),
                                    "phone": h.get('dutyTel1', ''),
                                    "distance": f"{h.get('straight_dist', 0):.1f}km"
                                }

                            st.rerun()

                    if st.session_state.bulk_queue:
                        q = st.session_state.bulk_queue
                        total = len(q)

                        completed = 0
                        for _h in q:
                            nm = _h.get('dutyName')
                            s = get_effective_status(st.session_state.call_results.get(nm, {}))
                            if s in ['accepted', 'rejected', 'failed','ended']:
                                completed += 1

                        active_bulk = len([
                            nm for nm in st.session_state.calling_in_progress
                            if nm in st.session_state.bulk_hospital_names
                        ])
                        started = min(st.session_state.bulk_idx, total)
                        queued = max(0, total - started)

                        if st.session_state.bulk_running:
                            st.info(f"📞 일괄 통화 진행 중... (대기 {queued} / 진행 {active_bulk} / 완료 {completed} / 총 {total})")
                            st.progress(completed / total if total else 0)
                        else:
                            if (started >= total) and (not st.session_state.bulk_done_shown):
                                st.session_state.bulk_done_shown = True
                                st.success("✅ 일괄 통화 발신 요청을 모두 전송했습니다. (통화 종료되는 병원부터 결과가 표시됩니다)")

                st.divider()
                
                st.markdown("###  진료 가능 병원 목록 (거리순)")
                @st.fragment(run_every=2.0)
                def _render_available_hospitals_live():
                    _pump_call_state_if_needed()
                    for h in st.session_state.available_hospitals:
                        hospital_name = h['dutyName']
                        call_status = st.session_state.call_results.get(hospital_name, {})
                
                        with st.container(border=True):
                            col1, col2, col3= st.columns([5, 2, 1])
                    
                            with col1:
                                st.markdown(f"**{hospital_name}**")
                        
                                status_text = ""
                                if get_effective_status(call_status) == 'queued':
                                    status_text = " |  대기중"
                                elif get_effective_status(call_status) in ['calling', 'requesting']:
                                    status_text = " |  발신 요청..."
                                elif get_effective_status(call_status) == 'in_call':
                                    status_text = " |  진행중"
                                elif get_effective_status(call_status) == 'ended':
                                    status_text = f" |  종료 - {get_effective_reason(call_status) or '통화 종료'} ({call_status.get('time', '')})"
                                elif get_effective_status(call_status) == 'accepted':
                                    status_text = f" |  완료: 수용 ({call_status.get('time', '')})"
                                elif get_effective_status(call_status) == 'rejected':
                                    status_text = f" |  완료: 거절 - {get_effective_reason(call_status) or '알 수 없음'} ({call_status.get('time', '')})"
                                elif get_effective_status(call_status) == 'failed':
                                    status_text = f" |  완료: 실패 - {get_effective_reason(call_status) or '알 수 없음'} ({call_status.get('time', '')})"
                        
                                st.caption(f"📍 직선거리: {h['straight_dist']:.1f}km{status_text}")
                    
                            with col2:
                                st.markdown(f"📞 {h.get('dutyTel1', '전화번호 없음')}")
                    
                            with col3:
                                is_disabled = get_effective_status(call_status) in ['queued', 'requesting', 'calling', 'in_call', 'accepted', 'rejected']
                                status = get_effective_status(call_status)
                                if status == 'queued':
                                    button_text = '대기'
                                elif status in ['requesting', 'calling', 'in_call']:
                                    button_text = '진행중'
                                elif status in ['accepted', 'rejected', 'failed']:
                                    button_text = '완료'
                                else:
                                    button_text = 'Call'
                        
                                if st.button(
                                    f"📞 {button_text}",
                                    key=f"call_{h.get('hpid')}", # 불가 목록 수정 시에는 call_unavail_{h.get('hpid')} 로 유지
                                    type="secondary" if not is_disabled else "primary",
                                    width='stretch',
                                    disabled=is_disabled
                                ):
                                    # 1. 화면(UI) 상태를 즉시 '발신 요청 중'으로 변경
                                    st.session_state.calling_in_progress.add(hospital_name)
                                    st.session_state.call_results[hospital_name] = {
                                        "ui_status": "calling",
                                        "ui_reason": "",
                                        "server_status": "",
                                        "server_reason": "",
                                        "time": datetime.now().strftime("%H:%M:%S"),
                                        "phone": h.get('dutyTel1', ''),
                                        "distance": f"{h.get('straight_dist', 0):.1f}km"
                                    }
                                    
                                    # 2. 백그라운드 스레드에서 통신하도록 Future 객체 생성 (기존 일괄 통화 로직 재사용)
                                    executor = get_http_executor()
                                    patient_payload = build_patient_payload()
                                    future = executor.submit(_submit_make_call, h.get('dutyTel1', ''), patient_payload)
                                    
                                    # 3. Future를 bulk_futures 딕셔너리에 넣으면, 기존의 process_bulk_futures 함수가 알아서 완료 여부를 폴링함
                                    st.session_state.bulk_futures[hospital_name] = future
                                    
                                    # 4. 즉시 화면 갱신 (서버 응답을 기다리지 않으므로 멈춤 없음!)
                                    st.rerun()
                _render_available_hospitals_live()
                
        with tab2:
            if st.session_state.unavailable_hospitals:
                st.markdown("###  진료 불가 병원 목록")
                @st.fragment(run_every=2.0)
                def _render_unavailable_hospitals_live():
                    _pump_call_state_if_needed()
                    for h in st.session_state.unavailable_hospitals:
                        hospital_name = h.get('dutyName', '')
                        call_status = st.session_state.call_results.get(hospital_name, {})
                
                        with st.container(border=True):
                            col1, col2, col3 = st.columns([5, 2, 1])
                    
                            with col1:
                                st.markdown(f"**{hospital_name}**")
                        
                                status_text = ""
                                eff_status = get_effective_status(call_status)
                        
                                if eff_status == 'queued':
                                    status_text = " |  대기중"
                                elif eff_status in ['calling', 'requesting']:
                                    status_text = " |  발신 요청..."
                                elif eff_status == 'in_call':
                                    status_text = " |  진행중"
                                elif eff_status == 'ended':
                                    status_text = f" |  종료 - {get_effective_reason(call_status) or '통화 종료'} ({call_status.get('time', '')})"
                                elif eff_status == 'accepted':
                                    status_text = f" |  완료: 수용 ({call_status.get('time', '')})"
                                elif eff_status == 'rejected':
                                    status_text = f" |  완료: 거절 - {get_effective_reason(call_status) or '알 수 없음'} ({call_status.get('time', '')})"
                                elif eff_status == 'failed':
                                    status_text = f" |  완료: 실패 - {get_effective_reason(call_status) or '알 수 없음'} ({call_status.get('time', '')})"
                        
                                st.caption(f"📍 직선거리: {h.get('straight_dist', 0):.1f}km{status_text}")
                                st.error(f"AI 예측 불가 사유: {h.get('reason_for_reject', '-')}")
                    
                            with col2:
                                st.markdown(f"📞 {h.get('dutyTel1', '전화번호 없음')}")
                    
                            with col3:
                                is_disabled = eff_status in ['queued', 'requesting', 'calling', 'in_call', 'accepted', 'rejected']
                        
                                if eff_status == 'queued': button_text = '대기'
                                elif eff_status in ['requesting', 'calling', 'in_call']: button_text = '진행중'
                                elif eff_status in ['accepted', 'rejected', 'failed']: button_text = '완료'
                                else: button_text = 'Call'
                        
                                if st.button(
                                    f"📞 {button_text}",
                                    key=f"call_{h.get('hpid')}", # 불가 목록 수정 시에는 call_unavail_{h.get('hpid')} 로 유지
                                    type="secondary" if not is_disabled else "primary",
                                    width='stretch',
                                    disabled=is_disabled
                                ):
                                    # 1. 화면(UI) 상태를 즉시 '발신 요청 중'으로 변경
                                    st.session_state.calling_in_progress.add(hospital_name)
                                    st.session_state.call_results[hospital_name] = {
                                        "ui_status": "calling",
                                        "ui_reason": "",
                                        "server_status": "",
                                        "server_reason": "",
                                        "time": datetime.now().strftime("%H:%M:%S"),
                                        "phone": h.get('dutyTel1', ''),
                                        "distance": f"{h.get('straight_dist', 0):.1f}km"
                                    }
                                    
                                    # 2. 백그라운드 스레드에서 통신하도록 Future 객체 생성 (기존 일괄 통화 로직 재사용)
                                    executor = get_http_executor()
                                    patient_payload = build_patient_payload()
                                    future = executor.submit(_submit_make_call, h.get('dutyTel1', ''), patient_payload)
                                    
                                    # 3. Future를 bulk_futures 딕셔너리에 넣으면, 기존의 process_bulk_futures 함수가 알아서 완료 여부를 폴링함
                                    st.session_state.bulk_futures[hospital_name] = future
                                    
                                    # 4. 즉시 화면 갱신 (서버 응답을 기다리지 않으므로 멈춤 없음!)
                                    st.rerun()
                _render_unavailable_hospitals_live()
            else:
                st.info("진료 불가 예측 병원이 없습니다.")
        
        js_code = """
            <script>
                var element = window.parent.document.getElementById("analysis_result");
                if (element) {
                    element.scrollIntoView({behavior: "smooth", block: "start"});
                }
            </script>
        """
        components.html(js_code, height=0)

active_calls_end = bool(
    st.session_state.calling_in_progress
    or st.session_state.bulk_running
    or (hasattr(st.session_state, "bulk_futures") and len(st.session_state.bulk_futures) > 0)
    or (hasattr(st.session_state, "call_sse_listeners") and len(st.session_state.call_sse_listeners) > 0)
)

if (not hasattr(st, "fragment")) and active_calls_end and (not st.session_state.is_recording):
    st_autorefresh(interval=1000, key="call_autorefresh")
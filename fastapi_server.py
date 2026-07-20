# ==============================================================================
# 1. IMPORTS & CONFIGURATION
# ==============================================================================
import os
import json
import logging
import base64
import asyncio
import uvicorn
import re
import copy
from fastapi import FastAPI, WebSocket, BackgroundTasks,Form
from fastapi.responses import JSONResponse
from fastapi.websockets import WebSocketDisconnect
from twilio.rest import Client
import websockets
from collections import defaultdict, deque
from sse_starlette.sse import EventSourceResponse
from dotenv import load_dotenv
from EMT_prompt_streamlit import system_message,system_prompt
from pydantic import BaseModel
from fastapi.middleware.cors import CORSMiddleware
from typing import Dict, Optional, Any, List
import time as _time
import uuid
from datetime import datetime
from openai import AsyncOpenAI
load_dotenv()

# 기본 로깅 설정 (INFO 레벨 이상만 출력)
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger("SES_FastAPI")

# Configuration
TWILIO_ACCOUNT_SID = os.getenv('TWILIO_ACCOUNT_SID')
TWILIO_AUTH_TOKEN = os.getenv('TWILIO_AUTH_TOKEN')
PHONE_NUMBER_FROM = os.getenv('PHONE_NUMBER_FROM')
OPENAI_API_KEY = os.getenv('OPENAI_API_KEY')
DEEPGRAM_API_KEY = os.getenv('DEEPGRAM_API_KEY', "").strip()
raw_domain = os.getenv('DOMAIN', '')
DOMAIN = re.sub(r'(^\w+:|^)\/\/|\/+$', '', raw_domain)

PORT = int(os.getenv('PORT', 5050))
SYSTEM_MESSAGE = system_message
SYSTEM_PROMPT = system_prompt

VOICE = 'cedar'
LOG_EVENT_TYPES = [
    'error', 'response.content.done', 'rate_limits.updated', 'response.done',
    'input_audio_buffer.committed', 'input_audio_buffer.speech_stopped',
    'input_audio_buffer.speech_started', 'session.created'
]
SHOW_TIMING_MATH = False

# OpenAI 클라이언트
openai_client = AsyncOpenAI(api_key=OPENAI_API_KEY) if OPENAI_API_KEY else None

# Twilio 클라이언트
if not (TWILIO_ACCOUNT_SID and TWILIO_AUTH_TOKEN and PHONE_NUMBER_FROM and OPENAI_API_KEY):
    raise ValueError('Missing Twilio and/or OpenAI environment variables.')
client = Client(TWILIO_ACCOUNT_SID, TWILIO_AUTH_TOKEN)


# Outbound call retry controls (GA)
MAX_CALL_ATTEMPTS = int(os.getenv('MAX_CALL_ATTEMPTS', '1'))  # 총 시도 횟수(1이면 재시도 없음)
RETRY_DELAY_SEC = float(os.getenv('RETRY_DELAY_SEC', '5'))   # 재시도 전 대기(초)
CALL_RING_TIMEOUT = int(os.getenv('CALL_RING_TIMEOUT', '25'))  # 수신자가 받기 전까지 울리는 최대 시간(초)
# 예: RETRY_ON_STATUSES="busy,no-answer,failed,canceled"
RETRY_ON_STATUSES = set(
    s.strip() for s in os.getenv('RETRY_ON_STATUSES', 'busy,no-answer,failed,canceled').split(',') if s.strip()
)

# 통화 내용 저장: 파일 기반 (DB 전환을 고려해 I/O를 함수로 분리)
# - 세션별 폴더: {CALL_LOG_DIR}/{session_id}/
# - 대화 로그: transcript.jsonl (JSON Lines, append-safe)
# - 메타데이터: meta.json (환자정보/전화번호/상태 등, 필요 시 확장)
CALL_LOG_DIR = os.getenv("CALL_LOG_DIR", "call_logs")
os.makedirs(CALL_LOG_DIR, exist_ok=True)

# ==============================================================================
# 2. Global Constants & State Stores
# ==============================================================================

# 메타 데이터 파일 쓰기 충돌 방지용 락
META_FILE_LOCK = asyncio.Lock()

# 다중 통화 지원을 위한 환자 정보 저장소
PATIENT_DATA_STORE: Dict[str, dict] = {}

# ===== 통화 결과 저장소 =====
CALL_RESULTS_STORE: Dict[str, dict] = {}  # {session_id: {"status": "accepted/rejected", "reason": ""}}
# Call SID -> Session ID 매핑 저장소
CALL_SID_TO_SESSION: Dict[str, str] = {}

# ===== Deepgram Browser STT state ====
STT_STATE = {}
# SSE 클라이언트 관리
sse_clients = defaultdict(list)  # {session_id: [queue1, queue2, ...]}
# SSE 히스토리 버퍼 (최근 10개 이벤트 저장)
SSE_HISTORY = {}  # {session_id: deque(maxlen=10)}



# ==================== Call Status SSE (병원 통화 상태 Push) ====================
# - Streamlit이 /call_results 폴링 없이 "종료 이벤트"를 즉시 받도록 합니다.
call_sse_clients = defaultdict(list)  # {call_session_id: [queue1, queue2, ...]}
CALL_SSE_HISTORY: Dict[str, deque] = {}  # {call_session_id: deque(maxlen=20)}
_CALL_SSE_LAST_SIG: Dict[str, str] = {}  # {call_session_id: last_json_sig}


# ===== Human-in-the-loop (HITL): 병원 추가 질문을 Streamlit로 전달 후 답변을 받아 통화에 반영 =====
# - Realtime 모델이 환자정보로 답변할 수 없는 질문을 받으면 tool(request_user_info)을 호출
# - 서버는 질문을 Call SSE로 Streamlit에 push
# - Streamlit 사용자가 답변을 입력해 /call/human_answer/{session_id} 로 전달
# - 서버는 답변을 Realtime 대화에 주입하여 병원에게 전달

HITL_PENDING: Dict[str, deque] = {}                 # {session_id: deque([ {question_id, question, ...}, ... ])}
HITL_CONTROL_QUEUES: Dict[str, asyncio.Queue] = {}  # {session_id: asyncio.Queue}
HITL_LAST_FORWARDED: Dict[str, dict] = {}           # {session_id: {"text": str, "ts": float}}


# ==============================================================================
# 3. Pydantic Models
# ==============================================================================

# ===== Pydantic 모델 정의 =====
class PatientInfo(BaseModel):
    성별: str
    나이: str
    보호자_동행_여부: str = ""
    활력징후: dict = {}
    주호소: str = ""
    동반증상: str = ""
    손상기전: str = ""
    의식상태: str = ""
    발병시각: str = ""
    과거력: str = ""
    추가요청: str = ""

class CallRequest(BaseModel):
    patient_info: PatientInfo
    phone_number: str


class HumanAnswerRequest(BaseModel):
    answer: str
    question_id: Optional[str] = ""


class UISyncRequest(BaseModel):
    # UI에서 수정한 값을 서버 세션(extracted_data)에 반영
    # - set: { "cc": "...", "mechanism": "...", "vitals": {"sbp": 120, ...} }
    # - clear: ["mechanism", "extra_request", "vitals.sbp"]
    set: Dict[str, Any] = {}
    clear: List[str] = []


# ==============================================================================
# 4. Utility Functions (Helpers)
# ==============================================================================
def _status_to_reason(status: str) -> str:
    mapping = {
        'busy': '상대방이 통화를 거절했거나 통화중입니다(busy).',
        'no-answer': '상대방이 전화를 받지 않았습니다(no-answer).',
        'failed': '발신에 실패했습니다(failed).',
        'canceled': '호출이 취소되었습니다(canceled).',
        'completed': '통화가 종료되었습니다(completed).',
        'status_timeout': '통화 상태 확인 시간이 초과되었습니다.',
    }
    return mapping.get(status, f'통화 상태: {status}')

def _session_dir(session_id: str) -> str:
    return os.path.join(CALL_LOG_DIR, session_id)

def _transcript_path(session_id: str) -> str:
    return os.path.join(_session_dir(session_id), "transcript.jsonl")

def _meta_path(session_id: str) -> str:
    return os.path.join(_session_dir(session_id), "meta.json")

def _ensure_session_dir(session_id: str) -> None:
    os.makedirs(_session_dir(session_id), exist_ok=True)

def meta_upsert(session_id: str, patch: dict) -> None:
    """Upsert meta.json (file-backed). Later you can replace this with DB upsert."""
    _ensure_session_dir(session_id)
    path = _meta_path(session_id)
    meta = {}
    try:
        if os.path.exists(path):
            with open(path, "r", encoding="utf-8") as f:
                meta = json.load(f) or {}
    except Exception:
        meta = {}

    meta.update(patch or {})
    with open(path, "w", encoding="utf-8") as f:
        json.dump(meta, f, ensure_ascii=False, indent=2)

async def meta_upsert_async(session_id: str, patch: dict) -> None:
    """meta_upsert를 별도 스레드에서 비동기로 실행 (Race Condition 방지)"""
    async with META_FILE_LOCK:  # 락을 획득한 1개 작업만 진입 가능
        await asyncio.to_thread(meta_upsert, session_id, patch)

def transcript_append(session_id: str, role: str, text: str, timestamp: str) -> None:
    """Append one transcript record to transcript.jsonl."""
    _ensure_session_dir(session_id)
    rec = {"role": role, "text": text, "timestamp": timestamp}
    with open(_transcript_path(session_id), "a", encoding="utf-8") as f:
        f.write(json.dumps(rec, ensure_ascii=False) + "\n")

async def transcript_append_async(session_id: str, role: str, text: str, timestamp: str) -> None:
    # file I/O offload to avoid blocking the event loop
    await asyncio.to_thread(transcript_append, session_id, role, text, timestamp)

def transcript_read(session_id: str, limit: Optional[int] = None) -> list:
    """Read transcript.jsonl into a list. (DB로 바꾸려면 여기만 교체)"""
    path = _transcript_path(session_id)
    if not os.path.exists(path):
        return []
    out = []
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                out.append(json.loads(line))
            except Exception:
                continue
    if limit is not None:
        return out[-limit:]
    return out

async def push_to_call_sse_clients(session_id: str, payload: dict):
    
    """Call SSE 클라이언트들에게 이벤트 푸시 (미리 직렬화하여 CPU 최적화)"""
    # 1. 여기서 딱 한 번만 JSON 직렬화 수행
    try:
        serialized_payload = json.dumps(payload, ensure_ascii=False)
    except Exception as e:
        logger.error(f"[SSE 직렬화 오류] {e}")
        return
    
    if session_id not in CALL_SSE_HISTORY:
        CALL_SSE_HISTORY[session_id] = deque(maxlen=20)
    CALL_SSE_HISTORY[session_id].append(serialized_payload)

    if session_id not in call_sse_clients or not call_sse_clients[session_id]:
        # 연결이 없어도 히스토리에 남겨두었다가, 다음 연결 시 재전송
        return

    dead_clients = []
    for q in call_sse_clients[session_id]:
        try:
            await q.put(serialized_payload)
        except Exception:
            dead_clients.append(q)

    for dead in dead_clients:
        try:
            call_sse_clients[session_id].remove(dead)
        except Exception:
            pass

async def emit_call_status(session_id: str, event: str = "status"):
    """CALL_RESULTS_STORE의 현재 값을 SSE로 방출 (중복 이벤트 디듀프 포함)"""
    if not session_id:
        return
    data = CALL_RESULTS_STORE.get(session_id)
    if data is None:
        return

    payload = {
        "type": "call_status",
        "event": event,
        "session_id": session_id,
        "data": data,
        "timestamp": _time.time()
    }

    # 동일 data 반복 푸시는 생략 (event가 다르면 허용)
    try:
        sig = json.dumps(data, ensure_ascii=False, sort_keys=True)
    except Exception:
        sig = str(data)
    if event == "status" and _CALL_SSE_LAST_SIG.get(session_id) == sig:
        return
    _CALL_SSE_LAST_SIG[session_id] = sig

    await push_to_call_sse_clients(session_id, payload)


async def emit_human_question(session_id: str, question_id: str, question: str, meta: Optional[dict] = None):
    """HITL: 병원 추가 질문을 Streamlit로 push"""
    if not session_id:
        return
    payload = {
        "type": "human_question",
        "session_id": session_id,
        "data": {
            "question_id": question_id,
            "question": question,
            "meta": meta or {}
        },
        "timestamp": _time.time(),
    }
    await push_to_call_sse_clients(session_id, payload)


async def emit_human_answer_ack(session_id: str, question_id: str, answer: str):
    """HITL: Streamlit에서 보낸 답변이 서버에 수신/처리되었음을 UI에 알림"""
    if not session_id:
        return
    payload = {
        "type": "human_answer_ack",
        "session_id": session_id,
        "data": {
            "question_id": question_id,
            "answer": answer,
        },
        "timestamp": _time.time(),
    }
    await push_to_call_sse_clients(session_id, payload)

async def cleanup_session_resources(session_id: str):
    """세션 종료 시 메모리 점유가 큰 리소스 해제"""
    if not session_id:
        return

    logger.info(f" [메모리 정리] 세션 리소스 해제 중: {session_id}")

    # 1. STT 상태 및 전사 텍스트 (가장 큼)
    if session_id in STT_STATE:
        STT_STATE.pop(session_id, None)

    # 2. HITL(추가질문) 관련 큐
    if session_id in HITL_CONTROL_QUEUES:
        HITL_CONTROL_QUEUES.pop(session_id, None)
    if session_id in HITL_PENDING:
        HITL_PENDING.pop(session_id, None)
    if session_id in HITL_LAST_FORWARDED:
        HITL_LAST_FORWARDED.pop(session_id, None)
    
    # 3. SSE 클라이언트 큐
    if session_id in sse_clients:
        sse_clients.pop(session_id, None)
    if session_id in SSE_HISTORY:
        SSE_HISTORY.pop(session_id, None)


    """ 
     주의: CALL_RESULTS_STORE와 PATIENT_DATA_STORE는 
     UI(Streamlit)에서 '통화 종료' 상태를 확인해야 하므로 
     즉시 삭제하지 않거나, 별도의 만료 로직(TTL)을 두는 것이 안전함.
     여기서는 메모리 누수의 주범인 'STT_STATE(오디오/텍스트)'와 'Queue'만 즉시 삭제합니다.
    """
    
    
# ==============================================================================
# 5. Core Logic: STT & Medical Extraction
# ==============================================================================    


# Part 1 - 실시간 STT 관련 함수
async def extract_medical_info_fast(text: str) -> dict:
    """
    LLM 증분 추출 - 짧은 텍스트도 정확히 분석
    """
    if not openai_client or not text:
        return {}
    
    system_prompt = SYSTEM_PROMPT
    
    try:
        response = await openai_client.chat.completions.create(
            model="gpt-4o-mini",
            messages=[
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": f"증분 텍스트: {text}"}
            ],
            response_format={"type": "json_object"},
            timeout=8
        )
        
        result = json.loads(response.choices[0].message.content)
        logger.debug(f"[LLM 응답] {json.dumps(result, ensure_ascii=False)}")
        return result
        
    except Exception as e:
        logger.error(f"[LLM 오류] {e}")
        return {}

    
async def async_extract_and_push(session_id: str, new_text: str):
    """
    증분 텍스트 분석 (재귀 호출 제거 -> while 루프 변경)
    """
    s = STT_STATE.get(session_id)
    if not s:
        return
    
    full_text = s.get("final_text", "").strip()
    if not full_text:
        return
    
    # 1. 현재 시점의 증분(새로 추가된 텍스트) 계산
    last_analyzed_text = s.get("last_analyzed_text", "")
    if last_analyzed_text and full_text.startswith(last_analyzed_text):
        incremental_text = full_text[len(last_analyzed_text):].strip()
    else:
        incremental_text = full_text
    
    # 2. 처리할 텍스트가 있다면 큐에 적재
    if "processing_queue" not in s:
        s["processing_queue"] = []
        
    if incremental_text and incremental_text not in s["processing_queue"]:
        s["processing_queue"].append(incremental_text)
        logger.debug(f"[큐 적재] {session_id}: '{incremental_text}' (대기: {len(s['processing_queue'])})")
    
    # 3. 이미 다른 작업이 루프를 돌고 있다면 종료 (중복 실행 방지)
    if s.get("llm_processing"):
        return
    
    # 4. 큐 처리 루프 시작
    s["llm_processing"] = True
    try:
        while s.get("processing_queue"):
            # 큐에서 하나 꺼내기 (FIFO)
            next_text = s["processing_queue"].pop(0)
            
            # 처리 시점의 최신 전체 텍스트 가져오기
            current_full_text = s.get("final_text", "").strip()
            
            logger.debug(f"[큐 처리] {session_id}: '{next_text}'")
            await _process_incremental_text(session_id, next_text, current_full_text)
            
    except Exception as e:
        logger.error(f"[LLM 오류] {e}", exc_info=True)
    finally:
        s["llm_processing"] = False

async def _process_incremental_text(session_id: str, incremental_text: str, full_text: str):
    """증분 텍스트 LLM 처리"""
    s = STT_STATE[session_id]
    
    logger.info(f"[LLM 시작] {session_id}")
    logger.debug(f"  증분: '{incremental_text}'")
    
    extracted = await extract_medical_info_fast(incremental_text)
    
    if not extracted:
        logger.debug(f"[LLM 결과 없음] {session_id}")
        s["last_analyzed_text"] = full_text  # 실패해도 기록
        return
    
    previous_data = copy.deepcopy(s["extracted_data"])
    
    # 기본 정보 - 덮어쓰기 + 발병시각
    for key in ["gender", "age", "guardian","onset_time"]: 
        if extracted.get(key) and extracted[key] not in ["", None]:
            old_val = s["extracted_data"].get(key, "")
            if old_val != extracted[key]:
                s["extracted_data"][key] = extracted[key]
                logger.debug(f"  [덮어쓰기] {key}: '{old_val}' → '{extracted[key]}'")
    
    # -------------------------
    # 증상 정보 - 누적 (개선된 중복 체크)
    # -------------------------
    symptom_keys = ["cc", "symptoms", "mechanism", "mental_status", "past_history", "extra_request"]
    
    def _normalize_text(text: str) -> str:
        """공백 제거 후 소문자로 정규화"""
        return re.sub(r'\s+', '', text.lower())
    
    for key in symptom_keys:
        new_val = extracted.get(key, "")
        if new_val and new_val not in ["", None]:
            old_val = s["extracted_data"].get(key, "")
            
            if not old_val:
                # 기존 값이 없으면 신규 입력
                s["extracted_data"][key] = new_val
                logger.debug(f"  [신규] {key}: '{new_val}'")
            else:
                # 기존 값이 있으면 누적
                # 1) 완전 포함 관계 체크 (공백 무시)
                old_normalized = _normalize_text(old_val)
                new_normalized = _normalize_text(new_val)
                
                if new_normalized in old_normalized:
                    logger.debug(f"  [스킵] {key}: 이미 포함됨")
                    continue
                
                # 2) 개별 키워드 중복 제거
                old_items = set(item.strip() for item in re.split(r'[,\s]+', old_val) if item.strip())
                new_items = set(item.strip() for item in re.split(r'[,\s]+', new_val) if item.strip())
                
                # 정규화된 형태로도 중복 체크
                old_norm_set = {_normalize_text(item) for item in old_items}
                unique_items = [item for item in new_items 
                                if _normalize_text(item) not in old_norm_set]
                
                if unique_items:
                    combined = old_val + ", " + " ".join(sorted(unique_items))
                    s["extracted_data"][key] = combined
                    logger.debug(f" [누적] {key}: '{old_val}' → '{combined}'")
                    logger.debug(f" [추가]: {unique_items}")
                else:
                    logger.debug(f" [스킵] {key}: 모두 중복")

    # 활력징후 - 덮어쓰기

    if extracted.get("vitals") and isinstance(extracted["vitals"], dict):
        if "vitals" not in s["extracted_data"]:
            s["extracted_data"]["vitals"] = {}
        
        for vk, vv in extracted["vitals"].items():
            if vv is not None:
                old_vv = s["extracted_data"]["vitals"].get(vk)
                if old_vv != vv:
                    s["extracted_data"]["vitals"][vk] = vv
                    logger.debug(f"  [활력징후] {vk}: {old_vv} → {vv}")
    
    # 분석 완료 기록
    s["last_analyzed_text"] = full_text
    
    # 변경 사항이 있을 때만 SSE 푸시
    if s["extracted_data"] != previous_data:
        logger.debug(f"[LLM 완료] {session_id}: UI 업데이트")
        
        await push_to_sse_clients(session_id, {
            "type": "extraction_complete",
            "data": s["extracted_data"],
            "final_text": s["final_text"],
            "incremental": incremental_text,
            "timestamp": _time.time()
        })
    else:
        logger.debug(f"[LLM 완료] {session_id}: 변경 없음")

# 디바운스 LLM 호출 (0.8초 대기 후 실행)
async def debounced_llm_call(session_id: str, delay: float = 0.8):
    """
    마지막 FINAL 전사 후 delay초 대기
    추가 음성 없으면 큐에 남은 것 처리
    """
    await asyncio.sleep(delay)
    
    s = STT_STATE.get(session_id)
    if not s:
        return
    
    # 큐에 대기 중인 텍스트가 있으면 처리
    if "processing_queue" in s and s["processing_queue"] and not s.get("llm_processing"):
        next_text = s["processing_queue"].pop(0)
        logger.debug(f"[디바운스 큐 처리] '{next_text}'")
        await async_extract_and_push(session_id, next_text)
        return
    
    # 전체 텍스트 중 미분석 부분이 있으면 처리
    full_text = s.get("final_text", "").strip()
    last_analyzed = s.get("last_analyzed_text", "")
    
    if full_text and full_text != last_analyzed:
        logger.debug(f"[디바운스 증분 처리]")
        await async_extract_and_push(session_id, full_text)
        
def _ensure_stt_session(session_id: str) -> dict:
    """UI 동기화가 WebSocket 연결보다 먼저 올 수도 있으므로 세션을 선제 생성"""
    if session_id not in STT_STATE:
        STT_STATE[session_id] = {
            "transcripts": [],
            "final_text": "",
            "last_event_at": _time.time(),
            "audio_bytes": 0,
            "extracted_data": {},
            "message_count": 0,
            "llm_processing": False,
            "last_analyzed_text": "",
            "pending_llm_task": None
        }
    if "extracted_data" not in STT_STATE[session_id] or not isinstance(STT_STATE[session_id].get("extracted_data"), dict):
        STT_STATE[session_id]["extracted_data"] = {}
    return STT_STATE[session_id]




# ==============================================================================
# 6. Core Logic: Call & HITL
# ==============================================================================   
async def _hitl_enqueue_question(session_id: str, question: str, why_needed: str = "", source: str = "tool") -> dict:
    """session별 pending 질문 큐에 추가하고 Streamlit(UI)로 push."""
    qid = str(uuid.uuid4())
    dq = HITL_PENDING.get(session_id)
    if dq is None:
        dq = deque()
        HITL_PENDING[session_id] = dq

    dq.append({
        "question_id": qid,
        "question": question,
        "why_needed": why_needed,
        "asked_at": _time.time(),
        "source": source,
    })

    # call status store에도 반영 (UI 표시용)
    if session_id in CALL_RESULTS_STORE:
        CALL_RESULTS_STORE[session_id]["awaiting_user"] = True
        CALL_RESULTS_STORE[session_id]["pending_question_count"] = len(dq)
        # UI 힌트용으로는 "가장 오래된 미답변"을 노출
        head = dq[0] if dq else {}
        CALL_RESULTS_STORE[session_id]["pending_question_id"] = head.get("question_id", "")
        CALL_RESULTS_STORE[session_id]["pending_question"] = head.get("question", "")
        CALL_RESULTS_STORE[session_id]["updated_at"] = datetime.now().isoformat(timespec="seconds")

    await emit_human_question(
        session_id,
        question_id=qid,
        question=question,
        meta={"why_needed": why_needed, "source": source},
    )
    await emit_call_status(session_id, event="status")
    return {"question_id": qid, "question": question, "why_needed": why_needed, "source": source}


def _resolve_hitl_question(session_id: str, target_qid: str = "") -> dict:
    """
    HITL 큐에서 특정 질문(target_qid)을 찾아 제거하고, 
    CALL_RESULTS_STORE의 대기 상태(pending count 등)를 갱신합니다.
    target_qid가 없으면 가장 오래된 질문(head)을 제거합니다.
    """
    dq = HITL_PENDING.get(session_id)
    if not dq:
        # 큐가 비어있을 때의 fallback
        return {'question_id': target_qid, 'question': '', 'why_needed': '', 'source': 'empty'}

    qitem = None
    
    # 1. target_qid가 지정된 경우: 해당 ID 검색 및 제거
    if target_qid:
        # deque 중간 삭제를 위해 재구성 (pop & append)
        temp_list = []
        while dq:
            item = dq.popleft()
            if qitem is None and item.get('question_id') == target_qid:
                qitem = item
            else:
                temp_list.append(item)
        
        # 남은 항목 복구
        for item in temp_list:
            dq.append(item)
            
    # 2. 찾지 못했거나 target_qid가 없는 경우: Head(가장 오래된 것) 제거
    if qitem is None and dq:
        qitem = dq.popleft()

    # 3. 큐가 비었으면 global dict에서 제거
    if not dq:
        HITL_PENDING.pop(session_id, None)

    # 4. CALL_RESULTS_STORE 상태 동기화 (남은 큐 개수 등 UI 반영용)
    if session_id in CALL_RESULTS_STORE:
        if dq:
            head = dq[0]
            CALL_RESULTS_STORE[session_id].update({
                'awaiting_user': True,
                'pending_question_count': len(dq),
                'pending_question_id': head.get('question_id', ''),
                'pending_question': head.get('question', '')
            })
        else:
            CALL_RESULTS_STORE[session_id]['awaiting_user'] = False
            for k in ['pending_question_count', 'pending_question', 'pending_question_id']:
                CALL_RESULTS_STORE[session_id].pop(k, None)
    
    return qitem or {'question_id': target_qid, 'question': '', 'source': 'empty'}


async def set_realtime_create_response(openai_ws, enabled: bool):
    """Realtime 세션의 VAD 자동응답(create_response) on/off.
    - HITL에서 사용자 답변을 기다리는 동안 병원(상대방) 발화에 모델이 자동응답하지 않도록 off
    """
    try:
        session_update = {
            "type": "session.update",
            "session": {
                "audio": {
                    "input": {
                        "turn_detection": {
                            "type": "server_vad",
                            "threshold": 0.7,
                            "prefix_padding_ms": 300,
                            "silence_duration_ms": 200,
                            "idle_timeout_ms": None,
                            "create_response": bool(enabled),
                            "interrupt_response": True,
                        }
                    }
                }
            },
        }
        await openai_ws.send(json.dumps(session_update))
    except Exception as e:
        logger.error(f"[HITL] session.update(create_response={enabled}) 실패: {e}")
        
async def send_initial_conversation_item(openai_ws, patient_data):
    """Send initial conversation with patient data so AI talks first."""
    
    # 활력징후 포맷팅
    vitals_text = ""
    if patient_data.get('활력징후'):
        vitals_list = []
        vitals = patient_data['활력징후']
        if 'systolic_bp' in vitals and 'diastolic_bp' in vitals:
            vitals_list.append(f"혈압 {vitals['systolic_bp']}/{vitals['diastolic_bp']} mmHg")
        if 'pulse_rate' in vitals:
            vitals_list.append(f"맥박 {vitals['pulse_rate']} BPM")
        if 'resp_rate' in vitals:
            vitals_list.append(f"호흡 {vitals['resp_rate']} 회/분")
        if 'body_temp' in vitals:
            vitals_list.append(f"체온 {vitals['body_temp']} °C")
        if 'blood_glucose' in vitals:
            vitals_list.append(f"혈당 {vitals['blood_glucose']} mg/dL")
        if 'spo2' in vitals:
            vitals_list.append(f"산소포화도 {vitals['spo2']}%")
        vitals_text = ", ".join(vitals_list)
    
    patient_info = f"""
                    - 성별/나이: {patient_data.get('나이', '')} {patient_data.get('성별', '')}
                    - 주호소: {patient_data.get('주호소', '')}
                    - 동반증상: {patient_data.get('동반증상', '')}
                    - 손상기전: {patient_data.get('손상기전', '')}
                    - 발병시각: {patient_data.get('발병시각', '')}
                    - 의식상태: {patient_data.get('의식상태', '')}
                    - 과거력: {patient_data.get('과거력', '')}
                    - 추가요청: {patient_data.get('추가요청', '')}
                    """
    if vitals_text:
        patient_info += f"- 활력징후: {vitals_text}\n"
    
    patient_info += """
위 정보를 바탕으로 병원 측에 환자 정보를 전달하고, 환자 수용 가능 여부를 확인하세요.
먼저 "환자 이송 관련하여 연락드렸습니다."라고 인사한 후 
patient_info의 실제 값이 있는 항목만 말하고 제공 받은 내용이 없다면 언급하지 않습니다. 값이 없는 항목은 그냥 말하지 말고, 바로 다음 정보로 넘어갑니다.
마지막으로 환자 수용 가능 여부를 확인하세요.

# 예시 대화

병원: 여보세요?
AI: 환자 이송 관련하여 연락드렸습니다. 
    50세 여자 환자이며 주호소는 어지러움으로 쓰러졌으며
    동반증상으로 오심, 구토, 좌측 편마비가 있고,
    발병시각은 30분전입니다. 의식은 명료합니다.
    (추가요청이 있는 경우) 추가 요청 사항도 간단히 전달합니다. 
    해당 환자 수용이 가능하신가요?
병원: 네, 가능합니다.
AI: [accept_patient 함수 호출] 감사합니다. 통화를 종료하겠습니다.

또는

병원: 죄송합니다만, 불가능합니다.
AI: 어떤 이유로 수용이 어려우신가요?
병원: 응급실 포화 상태입니다.
AI: [reject_patient 함수 호출 - reason: "응급실 포화"] 알겠습니다. 통화를 종료하겠습니다.
"""
    
    initial_conversation_item = {
        "type": "conversation.item.create",
        "item": {
            "type": "message",
            "role": "user",
            "content": [
                {
                    "type": "input_text",
                    "text": patient_info
                }
            ]
        }
    }
    await openai_ws.send(json.dumps(initial_conversation_item))
    await openai_ws.send(json.dumps({"type": "response.create"}))
    
async def initialize_session(openai_ws):
    """GA Realtime 세션 초기화 (speech-to-speech).

     수정 포인트 (GA)
    - session.input_audio_transcription X -> audio.input.transcription O
    - response.temperature X (미지원) -> 제거
    - VAD에 create_response=true 를 넣어야 사용자가 말하면 자동 응답이 생성됨
    """
    hitl_extra_instructions = """

[중요: 병원 추가 질문(HITL)]
- 병원(통화 상대)이 환자에 대해 추가로 질문했는데, 현재 대화에 제공된 환자 정보에 있는 정보라면 대답하세요.
- 현재 대화에 제공된 환자 정보로 **확실히 답할 수 없는 경우**에는 절대 임의로 추측하거나 "모르겠습니다"로 끝내지 마세요.
- 이 경우 반드시 tool `request_user_info`를 호출하여, 질문을 그대로 구급대원(사용자)에게 전달해 답변을 받아야 합니다.
- tool 호출 시 `question`에는 병원 질문을 원문에 가깝게 넣고, 필요한 경우 `why_needed`에 왜 필요한지 간단히 덧붙이세요.
- tool을 호출한 뒤에는 병원에게 "확인 후 답변드리겠습니다. 잠시만 기다려주세요."라고 짧게 말하고 대기하세요.
- 구급대원 답변이 도착하면 그 답변을 병원에게 간단명료하게 전달한 뒤, 통화를 이어가세요.

"""

    session_update = {
        "type": "session.update",
        "session": {
            "type": "realtime",
            "output_modalities": ["audio"],
            "instructions": (system_message or "") + hitl_extra_instructions,
            "audio": {
                "input": {
                    "format": {"type": "audio/pcmu"},
                    # 통화상대(병원) 음성을 텍스트로 저장하고 싶다면 여기 설정
                    "transcription": {
                        "model": "gpt-4o-mini-transcribe",
                        "language": "ko",
                        "prompt": ""
                    },
                    "turn_detection": {
                        "type": "server_vad",
                        "threshold": 0.7,
                        "prefix_padding_ms": 300,
                        "silence_duration_ms": 200,
                        "idle_timeout_ms": None,
                        "create_response": True,
                        "interrupt_response": True
                    }
                },
                "output": {
                    "format": {"type": "audio/pcmu"},
                    "voice": VOICE
                }
            },
            "tools": [
                {
                    "type": "function",
                    "name": "accept_patient",
                    "description": "병원 측에서 환자 수용이 가능하다고 답변한 경우 호출합니다.",
                    "parameters": {"type": "object", "properties": {}, "required": []}
                },
                {
                    "type": "function",
                    "name": "reject_patient",
                    "description": "병원 측에서 환자 수용이 불가능하다고 답변한 경우 호출합니다.",
                    "parameters": {
                        "type": "object",
                        "properties": {
                            "reason": {"type": "string", "description": "환자를 수용할 수 없는 이유"}
                        },
                        "required": ["reason"]
                    }
                }
                ,
                {
                    "type": "function",
                    "name": "request_user_info",
                    "description": "병원 질문에 답할 환자 정보가 부족할 때, 구급대원(사용자)에게 질문을 전달해 답변을 받아오도록 요청합니다.",
                    "parameters": {
                        "type": "object",
                        "properties": {
                            "question": {"type": "string", "description": "병원 측 질문(원문에 가깝게)"},
                            "why_needed": {"type": "string", "description": "(선택) 왜 필요한지"}
                        },
                        "required": ["question"]
                    }
                }
            ],
            "tool_choice": "auto"
        }
    }
    await openai_ws.send(json.dumps(session_update))

async def check_number_allowed(to):
    """Check if a number is allowed to be called."""
    try:
        incoming_numbers = client.incoming_phone_numbers.list(phone_number=to)
        if incoming_numbers:
            return True

        outgoing_caller_ids = client.outgoing_caller_ids.list(phone_number=to)
        if outgoing_caller_ids:
            return True

        return False
    except Exception as e:
        logger.error(f"Error checking phone number: {e}")
        return False
    
async def make_call(phone_number_to_call: str, session_id: str = None):
    """Make an outbound call (Webhook 방식).

    - Twilio 상태 폴링을 제거하고, status_callback 웹훅을 사용하여 상태 변화를 수신합니다.
    - 전화를 건 직후(initiated) 함수를 종료하며, 이후 상태(ringing, in-progress, completed 등)는
      /twilio/status/{session_id} 엔드포인트가 처리합니다.
    """
    if not phone_number_to_call:
        raise ValueError("Please provide a phone number to call.")

    is_allowed = await check_number_allowed(phone_number_to_call)
    if not is_allowed:
        if session_id and session_id in CALL_RESULTS_STORE:
            CALL_RESULTS_STORE[session_id]["status"] = "failed"
            CALL_RESULTS_STORE[session_id]["reason"] = f"The number {phone_number_to_call} is not allowed."
        raise ValueError(
            f"The number {phone_number_to_call} is not recognized as a valid outgoing number or caller ID."
        )

    # session_id를 media-stream URL 쿼리에 포함
    ws_url = f"wss://{DOMAIN}/media-stream"
    if session_id:
        ws_url = f"{ws_url}?session_id={session_id}"

    # Twilio 상태 변경 알림을 받을 웹훅 URL 설정
    # DOMAIN은 반드시 외부에서 접근 가능한 공인 IP 또는 도메인이어야 합니다.
    status_callback_url = f"https://{DOMAIN}/twilio/status/{session_id}"

    outbound_twiml = (
        f'<?xml version="1.0" encoding="UTF-8"?>'
        f'<Response><Connect><Stream url="{ws_url}" /></Connect></Response>'
    )

    attempts = max(1, int(MAX_CALL_ATTEMPTS))

    for attempt in range(1, attempts + 1):
        # 통화 결과 초기 상태
        if session_id and session_id in CALL_RESULTS_STORE:
            # 이미 accepted/rejected로 결정났으면 더 이상 발신하지 않음
            if CALL_RESULTS_STORE[session_id].get('status') in {'accepted', 'rejected'}:
                return
            CALL_RESULTS_STORE[session_id]['status'] = 'calling'
            await emit_call_status(session_id, event="calling")
            
            if attempt > 1:
                CALL_RESULTS_STORE[session_id]['reason'] = f"재시도 중... ({attempt}/{attempts})"

        logger.info(f" Outbound call start: {phone_number_to_call} (attempt {attempt})")
        
        def _create():
            return client.calls.create(
                from_=PHONE_NUMBER_FROM,
                to=phone_number_to_call,
                twiml=outbound_twiml,
                timeout=CALL_RING_TIMEOUT,
                # 웹훅 설정: 상태가 변할 때마다 이 URL로 POST 요청을 보냄
                status_callback=status_callback_url,
                status_callback_event=['initiated', 'ringing', 'answered', 'completed'],
                status_callback_method='POST'
            )

        try:
            call = await asyncio.to_thread(_create)
            
            if session_id:
                CALL_SID_TO_SESSION[call.sid] = session_id
                CALL_RESULTS_STORE[session_id]['call_sid'] = call.sid

            logger.info(f" Call created: sid={call.sid}")
            # 웹훅 방식이므로, 전화를 걸자마자 함수를 종료합니다.
            # 이후 상태 변화(ringing, answered 등)는 웹훅 엔드포인트가 알아서 처리합니다.
            return

        except Exception as e:
            logger.error(f" Call creation failed: {e}")
            
            should_retry = (attempt < attempts)
            if should_retry:
                if session_id and session_id in CALL_RESULTS_STORE:
                    CALL_RESULTS_STORE[session_id]['status'] = 'calling'
                    CALL_RESULTS_STORE[session_id]['reason'] = f"발신 오류: {e}. {RETRY_DELAY_SEC}초 후 재시도"
                await asyncio.sleep(RETRY_DELAY_SEC)
                continue
            
            # 최종 실패 처리
            if session_id and session_id in CALL_RESULTS_STORE:
                if CALL_RESULTS_STORE[session_id].get('status') not in {'accepted', 'rejected'}:
                    CALL_RESULTS_STORE[session_id]['status'] = 'failed'
                    CALL_RESULTS_STORE[session_id]['reason'] = str(e)
                    await emit_call_status(session_id, event="failed")
            return

# ==============================================================================
# 7. FastAPI App & Endpoints
# ==============================================================================

app = FastAPI()

# CORS 설정
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

@app.get("/call/stream/{session_id}")
async def call_stream(session_id: str):
    """통화 상태 SSE 스트림 (병원 통화 종료 이벤트 포함)"""

    async def event_generator():
        queue = asyncio.Queue()
        call_sse_clients[session_id].append(queue)
        logger.info(f"[CALL SSE 연결] {session_id}, 총 {len(call_sse_clients[session_id])}개 클라이언트")

        try:
            # 연결 시 히스토리 먼저 전송
            if session_id in CALL_SSE_HISTORY and CALL_SSE_HISTORY[session_id]:
                for historical_json in CALL_SSE_HISTORY[session_id]:
                    yield {"event": "history", "data": historical_json}

            # 현재 상태 init 전송
            if session_id in CALL_RESULTS_STORE:
                yield {
                    "event": "init",
                    "data": json.dumps({
                        "type": "call_init",
                        "session_id": session_id,
                        "data": CALL_RESULTS_STORE.get(session_id, {}),
                        "timestamp": _time.time()
                    })
                }

            # 실시간 업데이트 대기
            while True:
                try:
                    data_str = await asyncio.wait_for(queue.get(), timeout=15.0)
                    yield {"event": "update", "data": data_str}
                except asyncio.TimeoutError:
                    yield {"event": "keepalive", "data": json.dumps({"timestamp": _time.time()})}

        except asyncio.CancelledError:
            logger.info(f"[CALL SSE 종료] {session_id}")
        except Exception as e:
            logger.error(f"[CALL SSE 오류] {e}")
        finally:
            if queue in call_sse_clients.get(session_id, []):
                call_sse_clients[session_id].remove(queue)
            logger.info(f"[CALL SSE 연결 해제] {session_id}, 남은 클라이언트: {len(call_sse_clients.get(session_id, []))}")

    return EventSourceResponse(event_generator())


@app.post("/call/human_answer/{session_id}")
async def submit_human_answer(session_id: str, req: HumanAnswerRequest):
    """HITL: Streamlit 사용자가 병원 질문에 대한 답변을 서버로 전달"""
    answer = (req.answer or "").strip()
    if not answer:
        return JSONResponse(status_code=400, content={"ok": False, "error": "answer is required"})

    # 컨트롤 큐 확보 (media-stream 핸들러가 아직 큐를 만들지 않았을 수도 있음)
    if session_id not in HITL_CONTROL_QUEUES:
        HITL_CONTROL_QUEUES[session_id] = asyncio.Queue()

    await HITL_CONTROL_QUEUES[session_id].put({
        "type": "human_answer",
        "question_id": (req.question_id or ""),
        "answer": answer,
        "ts": _time.time(),
    })

    # UI 표시용 상태 업데이트
    if session_id in CALL_RESULTS_STORE:
        CALL_RESULTS_STORE[session_id]["last_user_answer"] = answer
        CALL_RESULTS_STORE[session_id]["last_user_answer_received_at"] = _time.time()
        CALL_RESULTS_STORE[session_id]["updated_at"] = datetime.now().isoformat(timespec="seconds")
        await emit_call_status(session_id, event="status")

    return {"ok": True}


# SSE 클라이언트에게 데이터 푸시 (히스토리 버퍼 추가)
async def push_to_sse_clients(session_id: str, data: dict):
    """SSE 클라이언트들에게 데이터 푸시 (미리 직렬화)"""
    # 1. 미리 JSON 직렬화
    try:
        serialized_data = json.dumps(data, ensure_ascii=False)
    except Exception as e:
        logger.error(f"[STT SSE 직렬화 오류] {e}")
        return
    
    # 2. 히스토리에 저장 (최대 10개)
    if session_id not in SSE_HISTORY:
        SSE_HISTORY[session_id] = deque(maxlen=10)
    SSE_HISTORY[session_id].append(serialized_data)
    
    if session_id not in sse_clients or not sse_clients[session_id]:
        logger.info(f"[SSE] 연결된 클라이언트 없음 (버퍼에 저장됨): {session_id}")
        return
    
    logger.info(f"[SSE 푸시] {session_id}: {len(sse_clients[session_id])}개 클라이언트")
    
    # 모든 연결된 클라이언트에게 전송
    dead_clients = []
    for queue in sse_clients[session_id]:
        try:
            await queue.put(serialized_data)
        except Exception as e:
            logger.error(f"[SSE] 큐 전송 실패: {e}")
            dead_clients.append(queue)
    
    # 끊긴 클라이언트 제거
    for dead in dead_clients:
        sse_clients[session_id].remove(dead)


# SSE 엔드포인트 (히스토리 먼저 전송)
@app.get("/stt/stream/{session_id}")
async def stt_stream(session_id: str):
    """SSE 스트림 - Streamlit이 구독"""
    
    async def event_generator():
        # 큐 생성 및 등록
        queue = asyncio.Queue()
        sse_clients[session_id].append(queue)
        logger.info(f"[SSE 연결] {session_id},  {len(sse_clients[session_id])}개 클라이언트")
        
        try:
            # 연결 시 히스토리 먼저 전송
            if session_id in SSE_HISTORY and SSE_HISTORY[session_id]:
                logger.info(f"[SSE 히스토리 전송] {session_id}: {len(SSE_HISTORY[session_id])}개 이벤트")
                for historical_json in SSE_HISTORY[session_id]:
                    yield {
                        "event": "history",
                        "data": historical_json
                        }
            
            # 현재 상태 먼저 전송
            if session_id in STT_STATE:
                s = STT_STATE[session_id]
                yield {
                    "event": "init",
                    "data": json.dumps({
                        "final_text": s.get("final_text", ""),
                        "extracted_data": s.get("extracted_data", {}),
                        "timestamp": _time.time()
                    })
                }
            
            # 실시간 업데이트 대기
            while True:
                try:
                    # 타임아웃을 두어 주기적으로 keepalive 전송
                    data_str = await asyncio.wait_for(queue.get(), timeout=15.0)
                    yield {
                        "event": "update",
                        "data": data_str
                    }
                except asyncio.TimeoutError:
                    # Keepalive
                    yield {
                        "event": "keepalive",
                        "data": json.dumps({"timestamp": _time.time()})
                    }
                
        except asyncio.CancelledError:
            logger.info(f"[SSE 종료] {session_id}")
        except Exception as e:
            logger.error(f"[SSE 오류] {e}")
        finally:
            # 큐 제거
            if queue in sse_clients[session_id]:
                sse_clients[session_id].remove(queue)
            logger.info(f"[SSE 연결 해제] {session_id}, 남은 클라이언트: {len(sse_clients[session_id])}")
    
    return EventSourceResponse(event_generator())


# Deepgram WebSocket 프록시 (디바운스 + keepalive)
@app.websocket("/dg/browser/{session_id}")
async def deepgram_browser_websocket(websocket: WebSocket, session_id: str):
    """브라우저 -> FastAPI -> Deepgram 중계 WebSocket"""
    await websocket.accept()
    logger.info(f"[Deepgram WS] 브라우저 연결: {session_id}")

    # HITL(병원 추가질문 답변)용 Deepgram 세션은 LLM 추출/환자정보 업데이트를 하지 않습니다
    hitl_mode = str(session_id).startswith(("hitl-", "hitl_", "hitl__"))
    
    if not DEEPGRAM_API_KEY:
        await websocket.send_json({"type": "error", "message": "DEEPGRAM_API_KEY not set"})
        await websocket.close()
        return
    
    api_key_clean = DEEPGRAM_API_KEY.strip().strip('"').strip("'")
    
    # 세션 초기화 시 last_analyzed_length 추가
    if session_id not in STT_STATE:
        STT_STATE[session_id] = {
            "transcripts": [],
            "final_text": "",
            "last_event_at": _time.time(),
            "audio_bytes": 0,
            "extracted_data": {},
            "message_count": 0,
            "llm_processing": False,
            "last_analyzed_text": "", 
            "pending_llm_task": None,
            "hitl_mode": hitl_mode,
            "last_sse_transcript_push_at": 0.0
        }
    
    dg_ws_url = (
        "wss://api.deepgram.com/v1/listen"
        "?model=nova-3"
        "&language=ko"
        "&punctuate=true"
        "&interim_results=true"
        "&smart_format=true"
        "&endpointing=400"
        "&utterance_end_ms=1000"
        "&vad_events=true"
    )
    
    try:
        ws_version = tuple(map(int, websockets.__version__.split('.')[:2]))
        auth_header = {"Authorization": f"Token {api_key_clean}"}
        
        if ws_version >= (10, 0):
            dg_connect = websockets.connect(dg_ws_url, additional_headers=auth_header)
        else:
            dg_connect = websockets.connect(dg_ws_url, extra_headers=auth_header)

        async with dg_connect as dg_ws:
            logger.info(f"[Deepgram] 연결 성공: {session_id}")
            
            async def forward_to_deepgram():
                """브라우저 → Deepgram"""
                audio_count = 0
                last_keepalive = _time.time()
                
                try:
                    while True:
                        try:
                            data = await asyncio.wait_for(websocket.receive(), timeout=5.0)
                        except asyncio.TimeoutError:
                            if (_time.time() - last_keepalive) > 5.0:
                                await dg_ws.send(json.dumps({"type": "KeepAlive"}))
                                last_keepalive = _time.time()
                            continue
                        
                        if "bytes" in data:
                            audio_bytes = data["bytes"]
                            await dg_ws.send(audio_bytes)
                            
                            s = STT_STATE[session_id]
                            s["audio_bytes"] += len(audio_bytes)
                            s["last_event_at"] = _time.time()
                            last_keepalive = _time.time()
                            
                            audio_count += 1
                            if audio_count % 40 == 0:
                                logger.debug(f"[Audio] {session_id}: {audio_count}개 청크, {s['audio_bytes']} bytes")
                            
                        elif "text" in data:
                            msg = json.loads(data["text"])
                            if msg.get("type") == "KeepAlive":
                                await dg_ws.send(json.dumps({"type": "KeepAlive"}))
                                
                except WebSocketDisconnect:
                    logger.error(f"[Deepgram] 브라우저 끊김: {session_id}")
                except Exception as e:
                    logger.error(f"[Deepgram] forward 오류: {e}")
            
            async def forward_from_deepgram():
                """Deepgram → 브라우저 + LLM 트리거"""
                try:
                    async for message in dg_ws:
                        try:
                            s = STT_STATE[session_id]
                            s["message_count"] += 1
                            
                            result = json.loads(message)
                            
                            if not isinstance(result, dict):
                                logger.error(f" [Deepgram 원본 데이터 확인] 타입: {type(result)}, 내용: {result}")
                                continue
                            
                            transcript = None
                            is_final = False
                            
                            # 전사 텍스트 추출
                            if result.get("type") == "Results":
                                channel = result.get("channel", {})
                                if isinstance(channel, dict):
                                    alternatives = channel.get("alternatives", [])
                                    if isinstance(alternatives, list) and len(alternatives) > 0:
                                        # alternatives의 첫 번째 요소가 dict인지도 확인
                                        first_alt = alternatives[0]
                                        if isinstance(first_alt, dict):
                                            transcript = first_alt.get("transcript", "").strip()
                                            is_final = result.get("is_final", False) or result.get("speech_final", False)
                            
                            elif "channel" in result:
                                channel = result.get("channel", {})
                                if isinstance(channel, dict):
                                    alternatives = channel.get("alternatives", [])
                                    if isinstance(alternatives, list) and len(alternatives) > 0:
                                        first_alt = alternatives[0]
                                        if isinstance(first_alt, dict):
                                            transcript = first_alt.get("transcript", "").strip()
                                            is_final = result.get("is_final", False)
                            # 전사 텍스트 처리
                            if transcript:
                                s["transcripts"].insert(0, transcript)
                                s["last_event_at"] = _time.time()
                                
                                if is_final:
                                    # 최종 텍스트 업데이트
                                    if s["final_text"]:
                                        s["final_text"] = s["final_text"].rstrip() + " " + transcript
                                    else:
                                        s["final_text"] = transcript
                                    
                                    logger.debug(f"[FINAL] {session_id}: '{transcript}'")
                                    
                                    # 디바운스 LLM 호출
                                    # - HITL 답변용(hitl_mode) 세션은 LLM 추출/환자정보 갱신을 하지 않음
                                    if not hitl_mode:
                                        if s.get("pending_llm_task"):
                                            s["pending_llm_task"].cancel()

                                        s["pending_llm_task"] = asyncio.create_task(
                                            debounced_llm_call(session_id, delay=0.3)
                                        )
                                else:
                                    if s["message_count"] % 10 == 0:
                                        logger.debug(f"[INTERIM] {session_id}: '{transcript[:30]}...'")
                                # HITL: Streamlit(서버 SSE)에도 전사 전달
                                # - Streamlit UI에서 '답변' 칸 자동 입력을 위해 사용
                                # - interim은 과도한 트래픽을 막기 위해 throttling
                                if hitl_mode:
                                    now = _time.time()
                                    last_push = s.get("last_sse_transcript_push_at", 0.0)
                                    if is_final or (now - last_push) > 0.4:
                                        s["last_sse_transcript_push_at"] = now
                                        await push_to_sse_clients(session_id, {
                                            "type": "hitl_transcript",
                                            "text": transcript,
                                            "is_final": is_final,
                                            "final_text": s.get("final_text", ""),
                                            "timestamp": now
                                        })

                                # 브라우저로 전송 (UI 업데이트용)
                                await websocket.send_json({
                                    "type": "transcript",
                                    "text": transcript,
                                    "is_final": is_final,
                                    "live_text": transcript
                                })
                                    
                        except json.JSONDecodeError:
                            pass
                        except Exception as e:
                            # 어디서 터진 건지 상세한 추적 로그(Traceback)를 남기도록 수정합니다.
                            logger.error(f"[Deepgram] 처리 오류: {e}", exc_info=True)
                            break
                            
                except Exception as e:
                    logger.error(f"[Deepgram] receive 오류: {e}")
            
            await asyncio.gather(
                forward_to_deepgram(),
                forward_from_deepgram()
            )
            
    except Exception as e:
        msg = f"{type(e).__name__}: {e}"
        logger.info(f"[Deepgram]  연결 실패: {msg}")
        
        if "401" in str(e):
            logger.error("[Deepgram] API Key 인증 실패!")
        
        try:
            await websocket.send_json({"type": "error", "message": msg})
        except:
            pass
    finally:
        try:
            await websocket.close()
        except:
            pass
        
        # 세션 통계
        if session_id in STT_STATE:
            s = STT_STATE[session_id]
            
            # 종료 시 대기 중인 LLM 태스크 취소
            if s.get("pending_llm_task"):
                s["pending_llm_task"].cancel()
            
            logger.debug(f"[Deepgram 종료] {session_id}")
            logger.debug(f"  - 오디오: {s['audio_bytes']} bytes")
            logger.debug(f"  - 메시지: {s['message_count']}개")
            logger.debug(f"  - 전사: {len(s['transcripts'])}개")
            logger.debug(f"  - 최종 텍스트: '{s['final_text'][:100]}...'")
            
        # [추가] 메모리 정리 함수 호출
        if session_id:
            await cleanup_session_resources(session_id)


# ===================== 엔드포인트 ======================
@app.get("/stt/state")
def stt_state(session_id: str):
    """폴링용 백업 엔드포인트"""
    s = STT_STATE.get(session_id, {
        "transcripts": [],
        "final_text": "",
        "last_event_at": 0.0,
        "audio_bytes": 0,
        "extracted_data": {},
        "llm_processing": False
    })
    return s

@app.get("/health")
async def health_check():
    return {
        "status": "healthy", 
        "message": "FastAPI server is running",
        "deepgram_configured": bool(DEEPGRAM_API_KEY),
        "active_stt_sessions": len(STT_STATE),
        "active_sse_clients": sum(len(clients) for clients in sse_clients.values())
    }



@app.post("/stt/ui_sync/{session_id}")
async def ui_sync_fields(session_id: str, req: UISyncRequest):
    """Streamlit UI에서 직접 수정/삭제한 값을 서버 세션(extracted_data)에 동기화"""
    s = _ensure_stt_session(session_id)
    ed = s["extracted_data"]

    # 1) clear 먼저 수행
    for key in (req.clear or []):
        if not key:
            continue
        if key.startswith("vitals."):
            sub = key.split(".", 1)[1]
            if isinstance(ed.get("vitals"), dict):
                ed["vitals"].pop(sub, None)
        else:
            ed.pop(key, None)

    # 2) set 적용 (덮어쓰기)
    for key, val in (req.set or {}).items():
        if key is None:
            continue
        if val is None:
            continue

        if key == "vitals" and isinstance(val, dict):
            if "vitals" not in ed or not isinstance(ed.get("vitals"), dict):
                ed["vitals"] = {}
            for vk, vv in val.items():
                if vv is not None:
                    ed["vitals"][vk] = vv
        elif isinstance(key, str) and key.startswith("vitals."):
            sub = key.split(".", 1)[1]
            if "vitals" not in ed or not isinstance(ed.get("vitals"), dict):
                ed["vitals"] = {}
            ed["vitals"][sub] = val
        else:
            ed[key] = val

    # (선택) 다른 클라이언트/탭이 있으면 즉시 반영되도록 SSE 푸시
    await push_to_sse_clients(session_id, {
        "type": "ui_sync",
        "data": ed,
        "timestamp": _time.time()
    })

    return {"ok": True, "data": ed}

@app.post("/twilio/status/{session_id}")
async def handle_twilio_status_callback(session_id: str, CallStatus: str = Form(...), CallSid: str = Form(None)):
    """Twilio Status Callback Webhook"""
    logger.info(f"[Webhook] {session_id} 상태 변경 -> {CallStatus} (Sid: {CallSid})")

    # 1. 상태 매핑 (Twilio -> 우리 서버)
    # UI(Streamlit)가 인식할 수 있는 상태(calling, in_call, ended, failed)로 변환합니다.
    status_map = {
        'initiated': 'calling',
        'ringing': 'calling',
        'in-progress': 'in_call',
        'completed': 'ended',
        'busy': 'failed',       
        'failed': 'failed',
        'no-answer': 'failed',  
        'canceled': 'failed'
    }
    
    new_status = status_map.get(CallStatus, CallStatus)
    
    # 메모리 정리: 통화가 연결되지 않고 끝난 경우
    if new_status in {'ended', 'failed'}: # failed 포함
        if CallSid and CallSid in CALL_SID_TO_SESSION:
            CALL_SID_TO_SESSION.pop(CallSid, None)
            logger.info(f" [메모리 정리] CALL_SID_TO_SESSION 해제: {CallSid}")
    
    # 2. 결과 저장소 업데이트
    if session_id in CALL_RESULTS_STORE:
        current_status = CALL_RESULTS_STORE[session_id].get('status')
        if current_status in {'accepted', 'rejected'} and new_status == 'ended':
            return {"ok": True, "msg": "status ignored (already decided)"}

        CALL_RESULTS_STORE[session_id]['status'] = new_status
        
        # 'failed' 상태인 경우, 원래 Twilio 상태(CallStatus)를 이용해 이유를 기록
        if new_status == 'failed':
            CALL_RESULTS_STORE[session_id]['reason'] = _status_to_reason(CallStatus)
        elif new_status == 'ended' and not CALL_RESULTS_STORE[session_id].get('reason'):
             CALL_RESULTS_STORE[session_id]['reason'] = "통화 종료"

    # 3. 변경된 상태를 UI로 즉시 전송 (SSE)
    await emit_call_status(session_id, event=new_status)

    # 4. 메타데이터(파일) 업데이트 (비동기)
    try:
        await meta_upsert_async(session_id, {
            "status": new_status,
            "updated_at": datetime.now().isoformat(timespec="seconds"),
            "twilio_status": CallStatus
        })
    except Exception as e:
        logger.error(f" meta 업데이트 실패: {e}")

    return {"ok": True}

# Part 2 - Twilio 관련 함수
# ===== 엔드포인트: 환자 정보 수신 및 전화 걸기 =====
@app.post("/make_call")
async def receive_patient_and_call(request: CallRequest, background_tasks: BackgroundTasks):
    """
    Streamlit에서 환자 정보를 받아서 저장하고, 전화를 겁니다.
    각 통화마다 고유한 session_id를 생성하여 다중 통화를 지원합니다.
    """    
    try:
        # 환자 정보 구성
        patient = request.patient_info
        patient_data = {
            "성별": patient.성별,
            "나이": patient.나이,
            "보호자_동행_여부": patient.보호자_동행_여부,
            "활력징후": patient.활력징후,
            "주호소": patient.주호소,
            "동반증상": patient.동반증상,
            "손상기전": patient.손상기전,
            "의식상태": patient.의식상태,
            "발병시각": patient.발병시각,
            "과거력": patient.과거력,
            "추가요청": patient.추가요청
        }
        
        # 고유 session_id 생성
        session_id = str(uuid.uuid4())
        PATIENT_DATA_STORE[session_id] = patient_data

        # 파일 로그(meta) 초기화 (추후 DB로 대체 가능)
        try:
            # await 추가 및 _async 함수 사용
            await meta_upsert_async(session_id, {
                "session_id": session_id,
                "created_at": datetime.now().isoformat(timespec="seconds"),
                "phone": request.phone_number,
                "patient_info": patient_data,
            })
        except Exception as _e:
            logger.error(f" meta.json 저장 실패: {_e}")
        
        # 통화 결과 초기화
        CALL_RESULTS_STORE[session_id] = {
            "status": "calling",
            "reason": "",
            "phone": request.phone_number
        }
        #  통화 상태 SSE init push
        await emit_call_status(session_id, event="init")
        
        logger.info(f" 환자 정보 수신 완료 (Session: {session_id}):")
        logger.debug(json.dumps(patient_data, indent=2, ensure_ascii=False))

        
        # 전화번호 검증
        phone_number = request.phone_number
        if not phone_number:
            CALL_RESULTS_STORE[session_id]["status"] = "failed"
            CALL_RESULTS_STORE[session_id]["reason"] = "전화번호가 필요합니다."
            return JSONResponse(
                status_code=400,
                content={"status": "error", "message": "전화번호가 필요합니다."}
            )
        
        # 백그라운드에서 전화 걸기 (session_id 전달)
        background_tasks.add_task(make_call, phone_number, session_id)
        
        return JSONResponse(
            status_code=200,
            content={
                "status": "success",
                "message": f"{phone_number}로 전화를 시작합니다.",
                "session_id": session_id,
                "patient_data": patient_data
            }
        )
        
    except Exception as e:
        logger.error(f" 오류 발생: {e}")
        return JSONResponse(
            status_code=500,
            content={"status": "error", "message": str(e)}
        )

@app.websocket('/media-stream')
async def handle_media_stream(websocket: WebSocket):
    """Handle WebSocket connections between Twilio and OpenAI."""
    logger.info("Client connected")
    await websocket.accept()

    current_call_sid = None
    #  Stream URL 쿼리로 session_id를 전달받아 병렬 통화 세션을 정확히 매핑합니다.
    current_session_id = websocket.query_params.get('session_id')
    try:
        async with websockets.connect(
            f"wss://api.openai.com/v1/realtime?model=gpt-realtime-mini",
            additional_headers={
                "Authorization": f"Bearer {OPENAI_API_KEY}"
            }
        ) as openai_ws:
            await initialize_session(openai_ws)
            stream_sid = None
            latest_media_timestamp = 0
            last_assistant_item = None
            mark_queue = []
            response_start_timestamp_twilio = None
            should_hangup = False

            # HITL: Streamlit로부터 들어오는 사용자 답변을 받아 Realtime에 주입하는 컨트롤 태스크
            hitl_task: Optional[asyncio.Task] = None

            async def hitl_control_consumer():
                nonlocal current_session_id
                while True:
                    try:
                        if openai_ws.state.name != 'OPEN': return
                        sid = current_session_id
                        if not sid:
                            await asyncio.sleep(0.2); continue
                        q = HITL_CONTROL_QUEUES.get(sid)
                        if not q:
                            await asyncio.sleep(0.2); continue
                        msg = await q.get()
                        if not isinstance(msg, dict): continue

                        if msg.get('type') == 'human_answer':
                            answer = (msg.get('answer') or '').strip()
                            if not answer: continue

                            # [수정] 복잡한 로직을 헬퍼 함수 호출로 대체
                            qid_in = (msg.get('question_id') or '').strip()
                            qitem = _resolve_hitl_question(sid, qid_in)
                            
                            qid = (qitem.get('question_id') or qid_in or '').strip()
                            question = (qitem.get('question') or '').strip()

                            # UI 업데이트 (답변 내용 반영)
                            if sid in CALL_RESULTS_STORE:
                                CALL_RESULTS_STORE[sid]['last_user_answer'] = answer
                                CALL_RESULTS_STORE[sid]['updated_at'] = datetime.now().isoformat(timespec='seconds')
                                await emit_call_status(sid, event='status')
                            
                            try:
                                await emit_human_answer_ack(sid, question_id=qid, answer=answer)
                            except Exception: pass
                            
                            # 남은 질문이 있으면 자동응답 OFF 유지, 없으면 ON
                            if sid in HITL_PENDING:
                                await set_realtime_create_response(openai_ws, enabled=False)
                            else:
                                await set_realtime_create_response(openai_ws, enabled=True)
                            
                            # 답변 주입
                            injected_text = f"[구급대원 답변 도착] 병원 질문: {question}\n답변: {answer}\n\n이 답변을 지금 전화 상대(병원)에게 간단명료하게 전달해라."
                            item = {'type': 'conversation.item.create', 'item': {'type': 'message', 'role': 'user', 'content': [{'type': 'input_text', 'text': injected_text}]}}
                            await openai_ws.send(json.dumps(item))
                            await openai_ws.send(json.dumps({'type': 'response.create'}))
                            logger.info(f"[HITL] 답변 주입 완료: session={sid} qid={qid}")

                    except asyncio.CancelledError: return
                    except Exception as e:
                        logger.error(f"[HITL] control_consumer 오류: {e}")
                        await asyncio.sleep(0.2)

            async def receive_from_twilio():
                """Receive audio data from Twilio and send it to the OpenAI Realtime API."""
                nonlocal stream_sid, latest_media_timestamp, current_call_sid, current_session_id, hitl_task
                try:
                    async for message in websocket.iter_text():
                        data = json.loads(message)
                        if data['event'] == 'media' and openai_ws.state.name == 'OPEN':
                            latest_media_timestamp = int(data['media']['timestamp'])
                            audio_append = {
                                "type": "input_audio_buffer.append",
                                "audio": data['media']['payload']
                            }
                            await openai_ws.send(json.dumps(audio_append))
                        elif data['event'] == 'start':
                            stream_sid = data['start']['streamSid']
                            current_call_sid = data['start']['callSid']

                            #  1) 우선 Stream URL 쿼리로 전달된 session_id 사용
                            if not current_session_id:
                                #  2) 혹시 쿼리가 비어있으면 callSid 매핑으로 복구
                                current_session_id = CALL_SID_TO_SESSION.get(current_call_sid)

                            #  3) 최후 fallback
                            if not current_session_id:
                                for sid, result in CALL_RESULTS_STORE.items():
                                    if result.get('status') == 'calling':
                                        current_session_id = sid
                                        break

                            # HITL control queue/task 준비
                            if current_session_id:
                                if current_session_id not in HITL_CONTROL_QUEUES:
                                    HITL_CONTROL_QUEUES[current_session_id] = asyncio.Queue()
                                if hitl_task is None or hitl_task.done():
                                    hitl_task = asyncio.create_task(hitl_control_consumer())

                            # 통화 시작으로 상태 변경
                            if current_session_id and current_session_id in CALL_RESULTS_STORE:
                                if CALL_RESULTS_STORE[current_session_id].get('status') == 'calling':
                                    CALL_RESULTS_STORE[current_session_id]['status'] = 'in_call'

                            #  통화 상태 SSE push
                            await emit_call_status(current_session_id, event="in_call")

                            # callSid -> session_id 매핑 저장
                            if current_call_sid and current_session_id:
                                CALL_SID_TO_SESSION[current_call_sid] = current_session_id

                            logger.info(f"Incoming stream has started {stream_sid}")
                            logger.info(f"Call SID: {current_call_sid}")
                            logger.info(f"Session ID: {current_session_id}")

                            # 전역 변수 의존성 제거
                            patient_payload = PATIENT_DATA_STORE.get(current_session_id, {})

                            # (선택 사항) 만약 환자 정보가 없으면 로그를 남기는 등 방어 코드 추가 가능
                            if not patient_payload:
                                logger.error(f"경고: 세션 {current_session_id}에 대한 환자 정보를 찾을 수 없습니다.")
                            await send_initial_conversation_item(openai_ws, patient_payload)

                            response_start_timestamp_twilio = None
                            latest_media_timestamp = 0
                            last_assistant_item = None
                            
                        elif data.get('event') == 'stop':
                            #  Twilio가 스트림을 종료할 때(상대가 갑자기 끊음 포함) 즉시 ended 처리
                            logger.info("Twilio stream stopped.")
                            if current_session_id and current_session_id in CALL_RESULTS_STORE:
                                if CALL_RESULTS_STORE[current_session_id].get('status') not in ['accepted', 'rejected', 'failed']:
                                    CALL_RESULTS_STORE[current_session_id]['status'] = 'ended'
                                    if not CALL_RESULTS_STORE[current_session_id].get('reason'):
                                        CALL_RESULTS_STORE[current_session_id]['reason'] = '통화가 중단되었습니다.'
                                    #  통화 상태 SSE push
                                    await emit_call_status(current_session_id, event="ended")


                            try:
                                # await 추가 및 _async 함수 사용
                                await meta_upsert_async(current_session_id, {
                                    "status": "ended",
                                    "reason": CALL_RESULTS_STORE[current_session_id].get("reason", ""),
                                    "updated_at": datetime.now().isoformat(timespec="seconds"),
                                })
                            except Exception as _e:
                                logger.error(f" meta.json 업데이트 실패(ended): {_e}")

                            # HITL cleanup
                            try:
                                if hitl_task and not hitl_task.done():
                                    hitl_task.cancel()
                            except Exception:
                                pass


                            if current_call_sid:
                                CALL_SID_TO_SESSION.pop(current_call_sid, None)

                            if openai_ws.state.name == 'OPEN':
                                await openai_ws.close()
                            try:
                                await websocket.close()
                            except Exception:
                                pass
                            return
                        
                        elif data['event'] == 'mark':
                            if mark_queue:
                                mark_queue.pop(0)

                except WebSocketDisconnect:
                    logger.info("Client disconnected.")
                    # (선택) 통화가 accept/reject로 끝난 게 아니라면 ended 처리
                    if current_session_id and current_session_id in CALL_RESULTS_STORE:
                        if CALL_RESULTS_STORE[current_session_id].get("status") not in ["accepted", "rejected", "failed"]:
                            CALL_RESULTS_STORE[current_session_id]["status"] = "ended"
                            CALL_RESULTS_STORE[current_session_id]["reason"] = (
                                CALL_RESULTS_STORE[current_session_id].get("reason") or "통화가 중단되었습니다."
                            )


                    # HITL cleanup
                    try:
                        if hitl_task and not hitl_task.done():
                            hitl_task.cancel()
                    except Exception:
                        pass

                    # 통화가 끊겼는데도 UI가 calling/in_call로 남지 않도록 ended 처리
                    if current_session_id and current_session_id in CALL_RESULTS_STORE:
                        if CALL_RESULTS_STORE[current_session_id].get('status') in ['calling', 'in_call']:
                            CALL_RESULTS_STORE[current_session_id]['status'] = 'ended'
                            if not CALL_RESULTS_STORE[current_session_id].get('reason'):
                                CALL_RESULTS_STORE[current_session_id]['reason'] = '통화 종료'

                    if current_call_sid:
                        CALL_SID_TO_SESSION.pop(current_call_sid, None)

                    if openai_ws.state.name == 'OPEN':
                        await openai_ws.close()

            async def send_to_twilio():
                """Receive events from the OpenAI Realtime API, send audio back to Twilio."""
                nonlocal stream_sid, last_assistant_item, response_start_timestamp_twilio, should_hangup
                try:
                    async for openai_message in openai_ws:
                        response = json.loads(openai_message)
                        # AI 응답 텍스트 저장
                        if response['type'] == 'response.output_audio_transcript.done':
                            transcript_text = response.get('transcript', '')
                            if transcript_text and current_session_id:
                                ts = datetime.now().strftime("%H:%M:%S")
                                await transcript_append_async(current_session_id, "assistant", transcript_text, ts)
                                logger.debug(f"[TRANSCRIPT] AI: {transcript_text}")
                        
                        # 사용자 음성 텍스트 저장
                        if response['type'] == 'conversation.item.input_audio_transcription.completed':
                            user_transcript = response.get('transcript', '')
                            if user_transcript and current_session_id:
                                ts = datetime.now().strftime("%H:%M:%S")
                                await transcript_append_async(current_session_id, "user", user_transcript, ts)
                                logger.debug(f"[TRANSCRIPT] User: {user_transcript}")
                            
                        if response['type'] == 'response.function_call_arguments.done':
                            function_name = response.get('name')
                            arguments = json.loads(response.get('arguments', '{}'))
                            
                            if function_name == 'accept_patient':
                                logger.info("환자 수용 가능 - 통화 종료")
                                should_hangup = True
                                
                                # 통화 결과 업데이트
                                if current_session_id:
                                    CALL_RESULTS_STORE[current_session_id] = {
                                        "status": "accepted",
                                        "reason": "수용 가능",
                                        "phone": CALL_RESULTS_STORE.get(current_session_id, {}).get("phone", "")
                                    }

                                # 통화 상태 SSE push
                                await emit_call_status(current_session_id, event="accepted")

                                try:
                                    # await 추가 및 _async 함수 사용
                                    await meta_upsert_async(current_session_id, {
                                        "status": "accepted",
                                        "reason": "수용 가능",
                                        "updated_at": datetime.now().isoformat(timespec="seconds"),
                                    })
                                except Exception as _e:
                                    logger.error(f" meta.json 업데이트 실패(accepted): {_e}")


                                function_output = {
                                    "type": "conversation.item.create",
                                    "item": {
                                        "type": "function_call_output",
                                        "call_id": response.get('call_id'),
                                        "output": "병원 측에 '감사합니다. 통화를 종료하겠습니다.'라고 말해라"
                                    }
                                }
                                await openai_ws.send(json.dumps(function_output))
                                await openai_ws.send(json.dumps({"type": "response.create"}))
                                
                            elif function_name == 'reject_patient':
                                reason = arguments.get('reason', '이유 없음')
                                logger.debug("환자 수용 불가")
                                logger.debug(f"사유: {reason}")
                                should_hangup = True
                                
                                # 통화 결과 업데이트
                                if current_session_id:
                                    CALL_RESULTS_STORE[current_session_id] = {
                                        "status": "rejected",
                                        "reason": reason,
                                        "phone": CALL_RESULTS_STORE.get(current_session_id, {}).get("phone", "")
                                    }

                                # 통화 상태 SSE push
                                await emit_call_status(current_session_id, event="rejected")

                                try:
                                    # await 추가 및 _async 함수 사용
                                    await meta_upsert_async(current_session_id, {
                                        "status": "rejected",
                                        "reason": reason,
                                        "updated_at": datetime.now().isoformat(timespec="seconds"),
                                    })
                                except Exception as _e:
                                    logger.error(f" meta.json 업데이트 실패(rejected): {_e}")


                                function_output = {
                                    "type": "conversation.item.create",
                                    "item": {
                                        "type": "function_call_output",
                                        "call_id": response.get('call_id'),
                                        "output": f"사유: {reason}. 병원 측에 '알겠습니다. 통화를 종료하겠습니다.'라고 말해라."
                                    }
                                }
                                await openai_ws.send(json.dumps(function_output))
                                await openai_ws.send(json.dumps({"type": "response.create"}))

                            elif function_name == 'request_user_info':
                                # HITL: 병원 질문에 답할 정보가 없을 때 Streamlit 사용자에게 질문 전달 (다중 질문 큐 지원)
                                try:
                                    question = (arguments.get('question') or arguments.get('q') or '').strip()
                                    why_needed = (arguments.get('why_needed') or arguments.get('why') or '').strip()

                                    if not current_session_id:
                                        # 세션이 확정되지 않은 상태면 일단 보류
                                        function_output = {
                                            'type': 'conversation.item.create',
                                            'item': {
                                                'type': 'function_call_output',
                                                'call_id': response.get('call_id'),
                                                'output': '세션이 아직 확정되지 않아 답변을 확인할 수 없습니다. 병원에게 잠시만 기다려달라고 말해라.'
                                            }
                                        }
                                        await openai_ws.send(json.dumps(function_output))
                                        await openai_ws.send(json.dumps({'type': 'response.create'}))
                                        continue

                                    if not question:
                                        question = '(질문 텍스트가 비어있음)'

                                    # 매우 근접한 중복(같은 질문이 연속 tool로 들어오는 케이스) 디듀프
                                    now = _time.time()
                                    last = HITL_LAST_FORWARDED.get(current_session_id) or {}
                                    if last.get('text') == question and (now - float(last.get('ts') or 0)) < 1.5:
                                        function_output = {
                                            'type': 'conversation.item.create',
                                            'item': {
                                                'type': 'function_call_output',
                                                'call_id': response.get('call_id'),
                                                'output': "이미 구급대원에게 확인 중이다. 병원에게 '확인 중입니다. 잠시만 기다려주세요.'라고 말하고 대기해라."
                                            }
                                        }
                                        await openai_ws.send(json.dumps(function_output))
                                        # (중복은 굳이 또 말하지 않음)
                                        continue

                                    rec = await _hitl_enqueue_question(
                                        current_session_id,
                                        question=question,
                                        why_needed=why_needed,
                                        source='tool'
                                    )
                                    HITL_LAST_FORWARDED[current_session_id] = {'text': question, 'ts': now}

                                    dq = HITL_PENDING.get(current_session_id)
                                    is_first = bool(dq) and len(dq) == 1

                                    # 사용자 답변을 기다리는 동안 병원 발화에 자동응답을 멈춤(첫 질문 때만)
                                    if is_first:
                                        await set_realtime_create_response(openai_ws, enabled=False)

                                    # function output: 첫 질문이면 '잠시만'을 말하게 하고, 추가 질문이면 반복 최소화
                                    if is_first:
                                        out_text = "병원에게 '확인 후 답변드리겠습니다. 잠시만 기다려주세요.'라고 말하고, 구급대원 답변이 도착할 때까지 대기해라."
                                    else:
                                        out_text = "추가 질문도 확인 중이다. 병원에게 '추가로 확인 중입니다. 잠시만 기다려주세요.'라고 말해라."

                                    function_output = {
                                        'type': 'conversation.item.create',
                                        'item': {
                                            'type': 'function_call_output',
                                            'call_id': response.get('call_id'),
                                            'output': out_text,
                                        }
                                    }
                                    await openai_ws.send(json.dumps(function_output))
                                    if is_first:
                                        await openai_ws.send(json.dumps({'type': 'response.create'}))

                                    logger.debug(f"[HITL] 질문 적재(tool): session={current_session_id} qid={rec.get('question_id')} queued={(len(dq) if dq else 0)} q={question}")

                                except Exception as _e:
                                    logger.error(f"[HITL] request_user_info 처리 오류: {_e}")
                        
                        if response['type'] == 'response.output_audio.delta' and response.get('delta'):
                            try:
                                audio_payload = base64.b64encode(base64.b64decode(response['delta'])).decode('utf-8')
                                audio_delta = {
                                    "event": "media",
                                    "streamSid": stream_sid,
                                    "media": {
                                        "payload": audio_payload
                                    }
                                }
                                await websocket.send_json(audio_delta)
                                
                                if response.get("item_id") and response["item_id"] != last_assistant_item:
                                    response_start_timestamp_twilio = latest_media_timestamp
                                    last_assistant_item = response["item_id"]
                                    if SHOW_TIMING_MATH:
                                        logger.error(f"Setting start timestamp for new response: {response_start_timestamp_twilio}ms")

                                await send_mark(websocket, stream_sid)
                                
                            except Exception as e:
                                logger.error(f"Error processing audio data: {e}")            
                        
                        if response['type'] == 'response.output_audio.done' and should_hangup:
                            logger.debug("\n오디오 전송 완료 - 3초 후 통화 종료")
                            await asyncio.sleep(3)
                            
                            if current_call_sid:
                                try:
                                    client.calls(current_call_sid).update(status='completed')
                                    logger.info(f" 통화 종료 완료: {current_call_sid}")
                                except Exception as e:
                                    logger.error(f" 통화 종료 실패: {e}")
                            
                            try:
                                await websocket.close()
                            except:
                                pass
                            return

                        if response.get('type') == 'input_audio_buffer.speech_started':
                            logger.info("Speech started detected.")
                            if last_assistant_item:
                                logger.info(f"Interrupting response with id: {last_assistant_item}")
                                await handle_speech_started_event()       
                except Exception as e:
                    logger.error(f"Error in send_to_twilio: {e}")

            async def handle_speech_started_event():
                """Handle interruption when the caller's speech starts."""
                nonlocal response_start_timestamp_twilio, last_assistant_item
                logger.info("Handling speech started event.")
                if mark_queue and response_start_timestamp_twilio is not None:
                    elapsed_time = latest_media_timestamp - response_start_timestamp_twilio
                    if SHOW_TIMING_MATH:
                        logger.debug(f"Calculating elapsed time for truncation: {latest_media_timestamp} - {response_start_timestamp_twilio} = {elapsed_time}ms")

                    if last_assistant_item:
                        if SHOW_TIMING_MATH:
                            logger.info(f"Truncating item with ID: {last_assistant_item}, Truncated at: {elapsed_time}ms")

                        truncate_event = {
                            "type": "conversation.item.truncate",
                            "item_id": last_assistant_item,
                            "content_index": 0,
                            "audio_end_ms": elapsed_time
                        }
                        await openai_ws.send(json.dumps(truncate_event))

                    await websocket.send_json({
                        "event": "clear",
                        "streamSid": stream_sid
                    })

                    mark_queue.clear()
                    last_assistant_item = None
                    response_start_timestamp_twilio = None

            async def send_mark(connection, stream_sid):
                if stream_sid:
                    mark_event = {
                        "event": "mark",
                        "streamSid": stream_sid,
                        "mark": {"name": "responsePart"}
                    }
                    await connection.send_json(mark_event)
                    mark_queue.append('responsePart')
                    
            await asyncio.gather(receive_from_twilio(), send_to_twilio())
    except Exception as e:
        logger.error(f"[Media Stream Error] {e}")
        
    finally:
        # [중요] 통화 종료 시 메모리 정리 함수 호출
        if current_session_id:
            logger.info(f"[Media Stream 종료] 세션 정리: {current_session_id}")
            await cleanup_session_resources(current_session_id)
        
        # 웹소켓 닫기 보장
        try:
            await websocket.close()
        except:
            pass
        
        
if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=PORT)
    

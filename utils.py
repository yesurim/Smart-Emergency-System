import requests
import xml.etree.ElementTree as ET
import math
import re
import json
import time
from datetime import datetime, timezone, timedelta
from openai import OpenAI
import pandas as pd


def convert_hospital_json_to_grouped_dataframe(hospital_raw_json):
    """
    병원 JSON 데이터를 병원별 1행으로 그룹화
    
    Args:
        hospital_raw_json: 병원 JSON 리스트
        
    Returns:
        DataFrame with columns: Hospital_Name, Messages
    """
    rows = []
    for hospital in hospital_raw_json:
        hospital_name = hospital['emergencyRoomName']
        if hospital['erMessages']:
            formatted_messages = []
            for msg in hospital['erMessages']:
                reason = msg.get('reason', '')
                message = msg.get('message', '')
                if reason and message:
                    formatted_messages.append(f"[{reason}] {message}")
                elif message:
                    formatted_messages.append(message)
            messages_str = ' / '.join(formatted_messages) if formatted_messages else ''
            rows.append({'Hospital_Name': hospital_name, 'Messages': messages_str})
        else:
            rows.append({'Hospital_Name': hospital_name, 'Messages': ''})
    df = pd.DataFrame(rows)
    return df

def dataframe_to_formatted_string(df):
    """DataFrame을 Markdown 테이블로 변환"""
    return df.to_markdown(index=False)

# ========================================
# 기존 함수들
# ========================================

# 1. 거리 계산 (Haversine)
def calculate_straight_distance(lat1, lon1, lat2, lon2):
    try:
        R = 6371
        dLat = math.radians(lat2 - lat1)
        dLon = math.radians(lon2 - lon1)
        a = math.sin(dLat/2)*math.sin(dLat/2) + \
            math.cos(math.radians(lat1))*math.cos(math.radians(lat2)) * \
            math.sin(dLon/2)*math.sin(dLon/2)
        c = 2 * math.atan2(math.sqrt(a), math.sqrt(1-a))
        return round(R * c, 2)
    except:
        return 9999

# 3. 공공데이터 API 호출 (범용)
def fetch_api_data(url, params):
    try:
        response = requests.get(url, params=params, timeout=10)
        if response.status_code != 200: return []
        root = ET.fromstring(response.content)
        items = root.find("body").find("items")
        if items is None: return []
        
        result = []
        for item in items:
            row = {}
            for child in item:
                row[child.tag] = child.text
            result.append(row)
        return result
    except:
        return []

def fetch_mediboard_lookup(region_code="11"):
    """
    Mediboard API에서 병원별 메시지를 수집하여
    구조화된 딕셔너리 리스트 형태로 반환
    Output 예시: [{'emergencyRoomName': '...', 'erMessages': [...], 'unavailableMessages': [...]}, ...]
    """
    url = f"https://mediboard.nemc.or.kr/api/v1/search/handy?searchCondition=regional&emogloca={region_code}&limit=300"
    headers = {"User-Agent": "Mozilla/5.0"}
    
    parsed_results = []

    try:
        response = requests.get(url, headers=headers, timeout=5)
        data = response.json()
        
        real_list = data.get("result", {}).get("data", [])
        
        for item in real_list:
            # 병원 기본 정보 추출
            hospital_name = item.get("emergencyRoomName")
            er_msgs = item.get("erMessages", [])
            unavailable_msgs = item.get("unavailableMessages", [])
            
            # 메시지가 하나라도 있는 경우에만 결과에 포함 (필요에 따라 이 조건은 제거 가능)
            if er_msgs or unavailable_msgs:
                hospital_entry = {
                    'emergencyRoomName': hospital_name,
                    'erMessages': [],
                    'unavailableMessages': []
                }

                # 1. erMessages
                for msg in er_msgs:
                    hospital_entry['erMessages'].append({
                        'message': msg.get('message', ''),
                        'category': msg.get('category', ''),
                        'reason': msg.get('reason', ''),
                        'detail': msg.get('detail', '')
                    })

                # 2. unavailableMessages
                for msg in unavailable_msgs:
                    hospital_entry['unavailableMessages'].append({
                        'message': msg.get('message', ''),
                        'category': msg.get('category', ''),
                        'reason': msg.get('reason', ''),
                        'detail': msg.get('detail', '')
                    })
                
                parsed_results.append(hospital_entry)

        return parsed_results

    except Exception as e:
        print(f"Error: {e}")
        return []


# 5. LLM 분석 (dataframe_grouped 타입으로 수정)
def analyze_with_llm(client, model_name, patient_info, hospital_data_list):
    try:
        # 시간 및 데이터 포맷팅
        now = datetime.now(timezone(timedelta(hours=9)))
        current_time = f"{now:%Y-%m-%d %H:%M} ({'월화수목금토일'[now.weekday()]}요일)"
        
        # dataframe_grouped 형식으로 변환
        # Step 1: JSON → Grouped DataFrame
        grouped_df = convert_hospital_json_to_grouped_dataframe(hospital_data_list)
        
        # Step 2: DataFrame → Markdown 문자열
        hospital_data = dataframe_to_formatted_string(grouped_df)

        prompt = f"""
# 역할
너는 응급실 환자-병원 매칭 시스템의 신중한 1차 필터이다. 진단이 아닌 필터링을 담당하며, 100% 명백한 불가 사유를 식별해야 한다.

# 원칙
- 기본값 = can_visit
- 100% 확실한 경우에만 cannot_visit
- 조금이라도 의심스러우면 → can_visit

---

현재 시각: {current_time}
환자: {patient_info}

# 병원 정보 (Markdown 테이블)
{hospital_data}

---

# 판단 프로세스

## Step 1: "불가" 키워드 확인
"불가" 발견했는가?
- 없음 → can_visit
- 있음 → Step 2

━━━━━━━━━━━━━━━━━━━━━━━━━━━━
     불가 키워드 함정 경고 
━━━━━━━━━━━━━━━━━━━━━━━━━━━━

"불가" 발견 ≠ cannot_visit 판단

반드시 확인:
1. 무엇이 불가인가?
2. 환자가 그 대상인가?
3. 시간이 일치하는가?

━━━━━━━━━━━━━━━━━━━━━━━━━━━━

## Step 2: 대상 확인

불가의 구체적 대상을 명확히 추출

 대상 불명확 → 즉시 can_visit

## Step 3: 환자 비교

환자가 불가 대상에 정확히 일치하는가?

 불일치 → 즉시 can_visit

## Step 4: 시간 확인

시간 제약 확인 및 비교

 시간 계산 불확실 → can_visit

## 최종 판단 전 재검증

1차 판단 완료 후:

 재검증 필수 
Q1: "~외 불가"를 "~는 불가"로 잘못 읽지 않았는가?
Q2: "제외"를 "포함"으로 잘못 해석하지 않았는가?
Q3: 시간대를 정확히 계산했는가?

→ 하나라도 의심스러우면 can_visit으로 변경!

---

# 출력 형식
{{
  "decisions": [
    {{"hospital": "병원명", "decision": "can_visit/cannot_visit", "reason": "근거"}}
  ]
}}

## 예시

예시 1:
제약: "경증 환자 불가"
현재: 경증 환자
잘못된 판단: can_visit 
올바른 판단: cannot_visit
이유: 환자가 정확히 불가 대상에 해당함.

예시 2:
제약: "17세 미만 불가"
현재: 18세
잘못된 판단: cannot_visit 
올바른 판단: can_visit 
이유: 환자가 불가 대상에 해당하지 않음.

예시 3:
제약: "응급 수술 불가"
현재: 응급 진료
잘못된 판단: cannot_visit 
올바른 판단: can_visit 
이유: 수술과 진료는 다름.

예시 4:
제약: "토요일 외 불가"
현재: 일요일
잘못된 판단: cannot_visit 
올바른 판단: can_visit 
이유: 시간 불일치.

예시 5:
제약: "응급실 포화"
현재: 응급 상황
잘못된 판단: can_visit 
올바른 판단: cannot_visit 
이유: 응급실 포화 상태.
"""  
        response = client.chat.completions.create(
            model=model_name,
            messages=[{"role": "user", "content": prompt}],
            temperature=0.0
        )
        content = response.choices[0].message.content
        
        return _parse_llm_json(content)

    except Exception as e:
        print(f">> LLM API Error: {e}")
        return []
    
def _parse_llm_json(text):
    """
    내부 헬퍼 함수: LLM 응답 텍스트에서 JSON 부분만 추출하여 파싱
    """
    try:
        if not text: return []
        
        # 마크다운 코드 블록 제거 또는 추출
        match = re.search(r'```(?:json)?\s*(.*?)\s*```', text, re.DOTALL)
        clean_text = match.group(1) if match else text
        
        # JSON 객체 범위({ ... }) 강제 추출
        json_match = re.search(r'(\{.*\})', clean_text, re.DOTALL)
        if json_match:
            clean_text = json_match.group(1)
            
        data = json.loads(clean_text)
        return data.get('decisions', [])
        
    except json.JSONDecodeError:
        print(f">> JSON Decode Fail. Raw text: {text[:50]}...")
        return []
    except Exception as e:
        print(f">> Parsing Error: {e}")
        return []

def analyze_with_retry(client, patient_info, hospital_data_list, model_name="GPT-4o", max_retries=3, min_threshold=0.9):
    """
    [Main] 재시도 로직이 포함된 LLM 분석 함수
    
    Args:
        client: LLM API 클라이언트 객체
        patient_info (str): 환자 정보
        hospital_data_list (list): 병원 데이터 리스트 (JSON 구조)
        model_name (str): 사용할 모델명
        max_retries (int): 최대 재시도 횟수
        min_threshold (float): 전체 병원 수 대비 성공 응답 비율 (0.9 = 90%)
    
    Returns:
        list: 판정 결과 리스트 ([{'hospital':..., 'decision':...}, ...])
    """
    if not hospital_data_list:
        return []

    expected_count = len(hospital_data_list)
    min_required = int(expected_count * min_threshold)
    
    decisions = []

    for attempt in range(1, max_retries + 1):
        # 1. 1회 분석 시도
        decisions = analyze_with_llm(client, model_name, patient_info, hospital_data_list)
        result_count = len(decisions)

        # 2. 성공 조건 검사 (임계치 이상 응답 시 성공)
        if result_count >= min_required:
            if attempt > 1:
                print(f"   재시도 {attempt}회 만에 성공: {result_count}/{expected_count}개 확보")
            return decisions

        # 3. 실패 시 로깅 및 대기
        print(f"   시도 {attempt}/{max_retries}: {result_count}/{expected_count}개만 응답 (기준: {min_required}개)")

        if attempt < max_retries:
            wait_time = 2 ** attempt  # 2, 4, 8초...
            print(f"      {wait_time}초 대기 후 재시도...")
            time.sleep(wait_time)
        else:
            print(f"   최종 실패: 확보된 {result_count}개 데이터로 진행합니다.")

    return decisions

def get_address_from_tmap(lat, lon, api_key):
    url = "https://apis.openapi.sk.com/tmap/geo/reversegeocoding"
    
    headers = {
        "appKey": api_key
    }
    
    # 파라미터 설정
    # coordType: WGS84GEO (일반적인 GPS 좌표계)
    # addressType: A04 (도로명주소)
    params = {
        "version": "1",
        "lat": lat,
        "lon": lon,
        "coordType": "WGS84GEO",
        "addressType": "A04", 
        "callback": "result"
    }
    
    try:
        response = requests.get(url, params=params, headers=headers)
        if response.status_code == 200:
            result = response.json()
            # Tmap이 반환하는 전체 주소 문자열 추출
            full_address = result['addressInfo']['fullAddress']
            return full_address
        else:
            return None
    except Exception as e:
        return None
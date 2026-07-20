"""
Deepgram FastAPI 프록시 방식 - Live Streaming Audio (UI 정리 버전)
브라우저 -> FastAPI -> Deepgram
"""
import streamlit as st
import streamlit.components.v1 as components
import os


def deepgram_live_transcriber(is_recording: bool = False):
    """
    Deepgram 프록시 방식의 브라우저 실시간 전사
    브라우저는 FastAPI 서버에만 연결하고, API Key는 서버에서만 사용

    Returns:
        str: 누적된 전사 텍스트
    """

    # FastAPI 서버 URL 가져오기
    fastapi_url = os.getenv("FASTAPI_SERVER_URL", "http://localhost:5050")
    # WebSocket URL로 변환
    ws_url = fastapi_url.replace("http://", "ws://").replace("https://", "wss://")

    # 세션 ID 생성
    if "dg_session_id" not in st.session_state:
        import uuid

        st.session_state.dg_session_id = str(uuid.uuid4())

    session_id = st.session_state.dg_session_id
    ws_endpoint = f"{ws_url}/dg/browser/{session_id}"

    html_code = f"""
<!DOCTYPE html>
<html>
<head>
  <meta charset="UTF-8">
  <style>
    * {{
      margin: 0;
      padding: 0;
      box-sizing: border-box;
    }}
    /* 전사 박스 */
    #transcript {{
      background: #f8f9fa;
      border: 1px solid #dee2e6;
      border-radius: 6px;
      padding: 4px 5px;
      min-height: 53px;
      max-height: 53px;
      overflow-y: auto;
      font-size: 14px;
      line-height: 1.6;
      color: #212529;
      justify-content: center;
    }}
    #transcript.empty {{
      color: #6c757d;
      font-style: italic;
    }}
    .transcript-item {{
      margin-bottom: 4px;
      margin-top: 3.5px;
      padding: 6px 8px;
      background: white;
      border-radius: 4px;
      min-height: 40px;
      display: flex;
      border-left: 3px solid #28a745;
      align-items: center;
    }}
  </style>
</head>
<body>
  <div id="transcript" class="empty">음성 인식 결과가 여기에 표시됩니다...</div>

  <script>
    const WS_URL = "{ws_endpoint}";
    const IS_RECORDING = {str(is_recording).lower()};

    let mediaRecorder = null;
    let socket = null;
    let allTranscripts = [];
    let mediaStream = null;

    const transcriptEl = document.getElementById('transcript');

    function appendTranscript(text, isFinal) {{
      if (!text || !text.trim()) return;

      if (isFinal) {{
        allTranscripts.push(text.trim());
        renderTranscripts();

        // Streamlit으로 전체 누적 텍스트 전송
        const fullText = allTranscripts.join(' ');
        sendToStreamlit(fullText);
      }}
    }}

    function renderTranscripts() {{
      if (allTranscripts.length === 0) {{
        transcriptEl.className = 'empty';
        transcriptEl.textContent = '음성 인식 결과가 여기에 표시됩니다...';
        return;
      }}

      transcriptEl.className = '';
      transcriptEl.innerHTML = allTranscripts
        .slice()
        .reverse()
        .map(t => `<div class="transcript-item">${{t}}</div>`)
        .join('');
    }}

    function sendToStreamlit(text) {{
      window.parent.postMessage({{
        type: 'streamlit:setComponentValue',
        value: text
      }}, '*');
    }}

    async function startRecording() {{
      try {{
        // 마이크 권한
        try {{
          mediaStream = await navigator.mediaDevices.getUserMedia({{
            audio: {{
              channelCount: {{ ideal: 1 }},
              sampleRate: {{ ideal: 16000 }},
              echoCancellation: {{ ideal: true }},
              noiseSuppression: {{ ideal: true }},
              autoGainControl: {{ ideal: true }}
            }}
          }});
        }} catch (micError) {{
          // 종료
          stopRecording();
          return;
        }}

        // WebSocket 연결 (FastAPI 서버로)
        try {{
          socket = new WebSocket(WS_URL);
        }} catch (wsError) {{
          stopRecording();
          return;
        }}

        socket.binaryType = 'arraybuffer';

        socket.onopen = () => {{
          startMediaRecorder();
        }};

        socket.onmessage = (event) => {{
          try {{
            const data = JSON.parse(event.data);

            if (data.type === 'transcript') {{
              const text = data.text || '';
              const isFinal = data.is_final || false;

              if (text.trim()) {{
                appendTranscript(text, isFinal);
              }}
            }} else if (data.type === 'error') {{
              stopRecording();
            }}
          }} catch (e) {{
            // ignore
          }}
        }};

        socket.onerror = () => {{
          stopRecording();
        }};

        socket.onclose = () => {{
          stopRecording();
        }};

      }} catch (error) {{
        stopRecording();
      }}
    }}

    function startMediaRecorder() {{
      if (!mediaStream) return;

      const mimeTypes = [
        'audio/webm;codecs=opus',
        'audio/webm',
        'audio/ogg;codecs=opus',
        'audio/ogg'
      ];

      let selectedMime = '';
      for (const mime of mimeTypes) {{
        if (MediaRecorder.isTypeSupported(mime)) {{
          selectedMime = mime;
          break;
        }}
      }}

      if (!selectedMime) {{
        stopRecording();
        return;
      }}

      try {{
        mediaRecorder = new MediaRecorder(mediaStream, {{
          mimeType: selectedMime
        }});
      }} catch (recError) {{
        stopRecording();
        return;
      }}

      mediaRecorder.ondataavailable = async (event) => {{
        if (!event.data || event.data.size === 0) return;
        if (!socket || socket.readyState !== WebSocket.OPEN) return;

        try {{
          // FastAPI /dg/browser/{session_id} 쪽에서 bytes를 받으므로 Blob 전송 유지
          socket.send(event.data);
        }} catch (sendError) {{
          // ignore
        }}
      }};

      mediaRecorder.onerror = () => {{
        stopRecording();
      }};

      // 150ms마다 전송
      mediaRecorder.start(150);
    }}

    function stopRecording() {{
      // MediaRecorder 종료
      if (mediaRecorder && mediaRecorder.state !== 'inactive') {{
        try {{ mediaRecorder.stop(); }} catch (e) {{}}
      }}

      // WebSocket 종료
      if (socket && socket.readyState === WebSocket.OPEN) {{
        try {{ socket.close(); }} catch (e) {{}}
      }}

      // MediaStream 종료
      if (mediaStream) {{
        try {{
          mediaStream.getTracks().forEach(track => track.stop());
        }} catch (e) {{}}
      }}

      mediaRecorder = null;
      mediaStream = null;
      socket = null;

      // 최종 텍스트 전송(있으면)
      if (allTranscripts.length > 0) {{
        const fullText = allTranscripts.join(' ');
        sendToStreamlit(fullText);
      }}
    }}

    // 초기 실행
    if (IS_RECORDING) {{
      setTimeout(() => startRecording(), 100);
    }} else {{
      // 녹음 중이면 중지
      if (socket) stopRecording();
    }}

    // 높이 자동 조정
    function adjustHeight() {{
      const height = Math.min(document.body.scrollHeight, 500);
      window.parent.postMessage({{
        type: 'streamlit:setFrameHeight',
        height: height
      }}, '*');
    }}

    adjustHeight();
    setInterval(adjustHeight, 500);
  </script>
</body>
</html>
    """

    return components.html(html_code, height=54, scrolling=True)
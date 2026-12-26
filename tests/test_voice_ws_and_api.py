"""Integration tests for FastAPI endpoints, WebSocket streaming, offline upload idempotency, anti-spam batching, and OTA."""

from __future__ import annotations

import base64
import io
import json
import wave
from pathlib import Path
from typing import Any

from fastapi.testclient import TestClient

from server.app import AppServices, create_app
from server.config import Settings
from server.stt import StreamingSttEngine
from server.tts import StreamingTtsEngine


def _make_wav_bytes(duration_ms: int = 100, sample_rate: int = 16000) -> bytes:
  buf = io.BytesIO()
  n = int(sample_rate * duration_ms / 1000)
  with wave.open(buf, "wb") as wf:
    wf.setnchannels(1)
    wf.setsampwidth(2)
    wf.setframerate(sample_rate)
    wf.writeframes(b"\x00\x00" * n)
  return buf.getvalue()


def _make_test_app(tmp_path: Path):
  settings = Settings(
    state_dir=tmp_path / "state",
    models_dir=tmp_path / "models",
    artifacts_dir=tmp_path / "artifacts",
    scan_root=tmp_path,
    router_provider="heuristic",
  )
  stt = StreamingSttEngine(model_dir=tmp_path / "no_stt")
  tts = StreamingTtsEngine(onnx_path=tmp_path / "no_tts.onnx")

  def fake_worker(job: dict[str, Any], on_progress: Any, is_cancelled: Any) -> tuple[str, str, str]:
    return "complete", "All checks passed cleanly.", ""

  svc = AppServices(settings, stt=stt, tts=tts, worker_runner=fake_worker)
  return create_app(settings, services=svc), svc


def test_health_update_and_apk_manifest(tmp_path: Path) -> None:
  app, svc = _make_test_app(tmp_path)
  with TestClient(app) as client:
    r = client.get("/health")
    assert r.status_code == 200
    assert r.json()["ok"] is True

    u = client.get("/update")
    assert u.status_code == 200
    assert "Voice Cockpit APK" in u.text

    m = client.get("/apk/manifest")
    assert m.status_code == 200
    assert m.json()["available"] is False

    # Create a dummy APK and confirm manifest + download work.
    svc.settings.apk_path.write_bytes(b"PK\x03\x04dummyapk")
    svc.settings.apk_build_id_path.write_text("20261226T000000Z-test\n", encoding="utf-8")
    m2 = client.get("/apk/manifest").json()
    assert m2["available"] is True
    assert m2["build_id"] == "20261226T000000Z-test"
    dl = client.get("/apk")
    assert dl.status_code == 200
    assert dl.content.startswith(b"PK")


def test_websocket_ping_text_turn_streaming_tts_and_safety(tmp_path: Path) -> None:
  app, _ = _make_test_app(tmp_path)
  with TestClient(app) as client:
    with client.websocket_connect("/ws/voice") as ws:
      hello = ws.receive_json()
      assert hello["type"] == "hello"

      # 1-second VPN handoff ping/pong.
      ws.send_json({"type": "ping", "ts": 12345})
      pong = ws.receive_json()
      assert pong["type"] == "pong"
      assert pong["ts"] == 12345

      # Send Lane B text command and expect streaming TTS PCM bytes + turn_result.
      ws.send_json(
        {
          "type": "capture_text",
          "capture_id": "cap_srv_1",
          "text": "What is the server status?",
          "phone_state": {"mode": "idle", "headset_connected": True},
        }
      )
      got_audio = False
      turn_res: dict[str, Any] | None = None
      while True:
        msg = ws.receive()
        if "bytes" in msg and msg["bytes"]:
          got_audio = True
        elif "text" in msg and msg["text"]:
          obj = json.loads(msg["text"])
          if obj.get("type") == "turn_result":
            turn_res = obj
            break
      assert got_audio is True
      assert turn_res is not None
      assert "Server is healthy" in turn_res["spoken_reply"]

      # Hard Y/N Safety Gate flow.
      ws.send_json(
        {
          "type": "capture_text",
          "capture_id": "cap_safe_1",
          "text": "delete temp files please",
          "phone_state": {"mode": "idle", "headset_connected": True},
        }
      )
      got_prompt = False
      while True:
        msg = ws.receive()
        if "text" in msg and msg["text"]:
          obj = json.loads(msg["text"])
          if obj.get("type") == "confirm_prompt":
            got_prompt = True
            assert obj["mode"] == "hard_yn"
          if obj.get("type") == "turn_result":
            break
      assert got_prompt is True

      # Cancel confirmation via voice "no".
      ws.send_json(
        {
          "type": "capture_text",
          "capture_id": "cap_safe_2",
          "text": "no",
          "phone_state": {"mode": "idle", "headset_connected": True},
        }
      )
      res2: dict[str, Any] | None = None
      while True:
        msg = ws.receive()
        if "text" in msg and msg["text"]:
          obj = json.loads(msg["text"])
          if obj.get("type") == "turn_result":
            res2 = obj
            break
      assert res2 is not None
      assert res2["decision"]["lane"] == "confirm"
      assert "Cancelled" in res2["spoken_reply"]

    fr = client.get("/flight-recorder").json()["records"]
    assert len(fr) >= 3


def test_offline_clip_upload_idempotency_and_inbox_range(tmp_path: Path) -> None:
  app, svc = _make_test_app(tmp_path)
  wav_b64 = base64.b64encode(_make_wav_bytes()).decode("ascii")
  with TestClient(app) as client:
    r1 = client.post(
      "/clips/upload",
      json={
        "capture_id": "offline_001",
        "text": "server status",
        "audio_base64": wav_b64,
        "phone_state": {"mode": "idle"},
      },
    )
    assert r1.status_code == 200
    assert r1.json()["duplicate"] is False

    # Retry with same capture_id must not re-execute.
    r2 = client.post(
      "/clips/upload",
      json={
        "capture_id": "offline_001",
        "text": "server status",
        "audio_base64": wav_b64,
        "phone_state": {"mode": "idle"},
      },
    )
    assert r2.status_code == 200
    assert r2.json()["duplicate"] is True

    # HTTP Range request support for seekable inbox audio.
    item = svc.store.create_inbox_item(
      task_name="Range test",
      headline="Range test ready",
      briefing_text="Testing HTTP range audio seek.",
      full_text="Full text.",
    )
    audio = client.get(f"/inbox/{item['id']}/audio", headers={"Range": "bytes=0-100"})
    assert audio.status_code == 206
    assert audio.headers["Accept-Ranges"] == "bytes"
    assert len(audio.content) == 101


def test_speaker_knock_streams_headline_and_worker_started(tmp_path: Path) -> None:
  app, svc = _make_test_app(tmp_path)
  with TestClient(app) as client:
    with client.websocket_connect("/ws/voice") as ws:
      hello = ws.receive_json()
      assert hello["type"] == "hello"

      # Opt into speaker knocks without headset.
      ws.send_json(
        {
          "type": "state_update",
          "phone_state": {"mode": "armed_listening", "headset_connected": False, "allow_speaker_knocks": True},
        }
      )
      # Spawn a worker via text turn and expect worker_started frame + turn_result.
      ws.send_json(
        {
          "type": "capture_text",
          "capture_id": "cap_wrk_1",
          "text": "build a quick summary script for tests",
          "phone_state": {"mode": "armed_listening", "headset_connected": False, "allow_speaker_knocks": True},
        }
      )
      saw_worker_started = False
      saw_knock = False
      saw_tts_end_reply_window = False
      for _ in range(40):
        msg = ws.receive()
        if "text" in msg and msg["text"]:
          obj = json.loads(msg["text"])
          if obj.get("type") == "worker_started":
            saw_worker_started = True
          if obj.get("type") == "inbox_knock":
            saw_knock = True
          if obj.get("type") == "tts_end" and obj.get("open_reply_window_ms") == 4000:
            saw_tts_end_reply_window = True
            break
      assert saw_worker_started is True
      assert saw_knock is True
      assert saw_tts_end_reply_window is True

"""Integration tests for FastAPI endpoints, WebSocket streaming, offline upload idempotency, anti-spam batching, and OTA."""

from __future__ import annotations

import base64
import io
import json
import wave
from pathlib import Path
from typing import Any

import pytest

from fastapi.testclient import TestClient

from server.app import AppServices, create_app
from server.config import Settings
from server.stt import StreamingSttEngine, StubSttSession
from server.tts import StreamingTtsEngine
from server.voice_ws import WORKER_ACKNOWLEDGMENTS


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


@pytest.mark.parametrize("keyword", ["Stop.", "pause"])
def test_playback_stop_bypasses_the_assistant(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, keyword: str) -> None:
  app, svc = _make_test_app(tmp_path)
  turns = iter(["please stop by tomorrow", keyword])

  class PlaybackStt:
    def accept_pcm16(self, pcm: bytes) -> None:
      assert len(pcm) == 3200

    def take_endpoint_text(self) -> str:
      return next(turns)

  monkeypatch.setattr(svc.stt, "create_playback_session", PlaybackStt)
  with TestClient(app) as client:
    with client.websocket_connect("/ws/playback-controls") as controls:
      assert controls.receive_json() == {"type": "ready"}
      controls.send_bytes(bytes(3200))
      controls.send_bytes(bytes(3200))
      assert controls.receive_json() == {"type": "stop"}
    assert client.get("/flight-recorder").json()["records"] == []


def test_worker_acknowledgment_and_active_status(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
  app, svc = _make_test_app(tmp_path)
  with TestClient(app) as client:
    def submit(**kwargs: Any) -> dict[str, Any]:
      return svc.store.create_job(
        job_id="job_visible", task_name=kwargs["task_name"], prompt=kwargs["prompt"], status="running"
      )

    monkeypatch.setattr(svc.workers, "submit_job", submit)
    result = client.post("/clips/upload", json={"capture_id": "background1", "text": "Implement a new login screen"}).json()
    assert result["spawned_jobs"][0]["job_id"] == "job_visible"
    assert result["spoken_reply"] in WORKER_ACKNOWLEDGMENTS
    svc.store.create_job(job_id="job_done", task_name="Old task", prompt="test", status="complete")
    svc.store.update_job("job_visible", progress="Running checks")
    active = client.get("/workers?active_only=true").json()["jobs"]
    assert [job["job_id"] for job in active] == ["job_visible"]
    assert active[0]["progress"] == "Running checks"
    assert len(client.get("/workers").json()["jobs"]) == 2
    svc.store.update_job("job_visible", status="failed", progress="Failed")
    assert client.get("/workers?active_only=true").json()["jobs"] == []

    def fail(**kwargs: Any) -> dict[str, Any]:
      raise RuntimeError("Worker unavailable")

    monkeypatch.setattr(svc.workers, "submit_job", fail)
    result = client.post("/clips/upload", json={"capture_id": "background2", "text": "Implement another login screen"}).json()
    assert "Could not start worker" in result["spoken_reply"]
    assert not any(phrase in result["spoken_reply"] for phrase in WORKER_ACKNOWLEDGMENTS)


@pytest.mark.parametrize("text", ["Implement a new login screen", "Give a worked example of Simpson's paradox"])
def test_worker_acknowledgments_rotate_and_preserve_duplicate_replies(
  tmp_path: Path, monkeypatch: pytest.MonkeyPatch, text: str
) -> None:
  app, svc = _make_test_app(tmp_path)
  submitted: list[dict[str, Any]] = []

  def submit(**kwargs: Any) -> dict[str, Any]:
    submitted.append(kwargs)
    return svc.store.create_job(
      job_id=f"job_{len(submitted)}", task_name=kwargs["task_name"], prompt=kwargs["prompt"], status="running"
    )

  monkeypatch.setattr(svc.workers, "submit_job", submit)
  monkeypatch.setattr(svc.tts, "_synth_sentence", lambda sentence: b"")
  replies = []
  with TestClient(app) as client:
    for i in range(len(WORKER_ACKNOWLEDGMENTS) + 1):
      payload = {"capture_id": f"rotation_{i}", "text": text}
      if i % 2:
        with client.websocket_connect("/ws/voice") as ws:
          assert ws.receive_json()["type"] == "hello"
          ws.send_json({"type": "capture_text", **payload})
          messages = []
          while not messages or messages[-1]["type"] != "turn_result":
            messages.append(ws.receive_json())
          result = messages[-1]
          assert [msg["type"] for msg in messages] == [
            "worker_started", "play_cue", "tts_start", "tts_end", "turn_result"
          ]
          assert messages[2]["text"] == result["spoken_reply"]
          assert messages[3]["open_reply_window_ms"] == 0
      else:
        response = client.post("/clips/upload", json=payload)
        assert response.status_code == 200
        result = response.json()
      assert len(result["spawned_jobs"]) == 1
      replies.append(result["spoken_reply"])
      duplicate = client.post("/clips/upload", json=payload).json()
      assert duplicate["duplicate"] is True
      assert duplicate["spoken_reply"] == result["spoken_reply"]

  assert 5 <= len(set(replies)) <= 10
  assert all(a != b for a, b in zip(replies, replies[1:]))
  assert replies[0] == replies[-1]  # Wraparound also avoids an immediate repeat.
  assert len(submitted) == len(replies)


@pytest.mark.parametrize("finalized", [False, True])
def test_delete_it_discards_the_capture_and_leaves_the_next_turn_clean(
  tmp_path: Path, monkeypatch: pytest.MonkeyPatch, finalized: bool
) -> None:
  app, svc = _make_test_app(tmp_path)
  draft = "Implement the original request"

  class DraftStt(StubSttSession):
    def accept_pcm16(self, pcm_bytes: bytes) -> None:
      super().accept_pcm16(pcm_bytes)
      self._preset_text = draft if self._bytes == 3200 else f"{draft}. Delete it!"

    def detect_control_keyword(self) -> str:
      return "" if finalized else super().detect_control_keyword()

  sessions = iter([DraftStt(), StubSttSession("server status")])
  monkeypatch.setattr(svc.stt, "create_session", lambda: next(sessions))
  with TestClient(app) as client, client.websocket_connect("/ws/voice") as ws:
    assert ws.receive_json()["type"] == "hello"
    ws.send_json({"type": "capture_start", "capture_id": "draft"})
    assert ws.receive_json()["type"] == "capture_ack"
    ws.send_bytes(bytes(3200))
    assert ws.receive_json()["text"] == draft
    ws.send_bytes(bytes(3200))
    if finalized:
      assert ws.receive_json()["type"] == "stt_partial"
      ws.send_json({"type": "capture_end", "capture_id": "draft"})
    assert ws.receive_json() == {
      "type": "capture_cancelled", "capture_id": "draft", "cue": "soft_tick", "restart_capture": True,
    }
    discarded = svc.store.get_capture("draft")
    assert discarded and discarded["status"] == "cancelled" and discarded["transcript"] == ""
    assert client.get("/flight-recorder").json()["records"] == []
    assert client.get("/workers").json()["jobs"] == []

    ws.send_json({"type": "capture_start", "capture_id": "fresh"})
    assert ws.receive_json()["type"] == "capture_ack"
    ws.send_json({"type": "capture_end", "capture_id": "draft"})
    ws.send_bytes(bytes(3200))
    assert ws.receive_json() == {"type": "stt_partial", "capture_id": "fresh", "text": "server status"}


def test_offline_delete_it_is_discarded_on_reconnect(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
  app, svc = _make_test_app(tmp_path)
  monkeypatch.setattr(
    svc.stt, "transcribe_wav_bytes", lambda wav: StubSttSession("Implement the original request. Delete it.").finalize()
  )
  with TestClient(app) as client:
    clip = {"capture_id": "discard-offline", "audio_base64": base64.b64encode(_make_wav_bytes()).decode()}
    for duplicate in (False, True):
      result = client.post("/clips/upload", json=clip).json()
      assert result == {"duplicate": duplicate, "capture_id": "discard-offline", "cancelled": True}
    assert not (svc.settings.clip_cache_dir / "discard-offline.wav").exists()
    assert client.get("/flight-recorder").json()["records"] == []
    assert client.get("/workers").json()["jobs"] == []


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


@pytest.mark.parametrize("consent", ["Yes please", "Yes, read it out loud"])
def test_inbox_offer_waits_for_phone_and_voice_consent(tmp_path: Path, consent: str) -> None:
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
      def receive_until(*types: str) -> dict[str, Any]:
        for _ in range(500):
          msg = ws.receive()
          if msg.get("text"):
            obj = json.loads(msg["text"])
            if obj.get("type") in types:
              return obj
        raise AssertionError(f"Missing WebSocket event {types}")

      events = {receive_until("worker_started", "inbox_sync", "inbox_knock")["type"] for _ in range(2)}
      assert events == {"worker_started", "inbox_sync"}
      ws.send_json({
        "type": "inbox_check",
        "phone_state": {"mode": "capturing", "allow_speaker_knocks": True},
      })
      offer = receive_until("inbox_knock")
      prompt = receive_until("tts_start")
      item = svc.store.get_inbox_item(offer["item_id"])
      assert prompt["text"] == f"{item['task_name']}. A message arrived. Would you like to hear it?"
      assert receive_until("tts_end")["open_reply_window_ms"] == 4000

      ws.send_json({
        "type": "capture_text", "capture_id": "inbox-yes", "text": consent,
        "phone_state": {"mode": "reply_window", "announced_item_id": str(offer["item_id"])},
      })
      command = receive_until("client_cmd")
      assert command["cmd"] == "play_item"
      assert command["audio_url"] == f"/inbox/{offer['item_id']}/audio"
      assert client.get(command["audio_url"]).content.startswith(b"RIFF")

      item = svc.store.create_inbox_item(task_name="Second", headline="Second ready", briefing_text="Second result", full_text="Second result")
      ws.send_json({"type": "inbox_check", "phone_state": {"mode": "playing", "allow_speaker_knocks": True}})
      ws.send_json({"type": "ping"})
      assert receive_until("inbox_knock", "pong")["type"] == "pong"
      ws.send_json({"type": "inbox_check", "phone_state": {"mode": "armed_listening", "allow_speaker_knocks": True}})
      assert receive_until("inbox_knock")["item_id"] == item["id"]
      receive_until("tts_end")
      ws.send_json({
        "type": "capture_text", "capture_id": "inbox-no", "text": "No",
        "phone_state": {"mode": "reply_window", "announced_item_id": str(item["id"])},
      })
      assert receive_until("client_cmd")["cmd"] == "defer_item"
      assert svc.store.get_inbox_item(item["id"])["status"] == "announced"


def test_read_inbox_aloud_after_the_reply_window(
  tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
  app, svc = _make_test_app(tmp_path)
  item = svc.store.create_inbox_item(
    task_name="Result", headline="Result ready", briefing_text="The report is ready.",
    full_text="Full report.", status="announced",
  )
  monkeypatch.setattr(svc.stt, "create_session", lambda: StubSttSession("Could you read it aloud?"))
  with TestClient(app) as client, client.websocket_connect("/ws/voice") as ws:
    assert ws.receive_json()["type"] == "hello"
    ws.send_json({
      "type": "capture_start", "capture_id": "read-aloud",
      "phone_state": {"mode": "capturing"},
    })
    assert ws.receive_json()["type"] == "capture_ack"
    ws.send_bytes(bytes(3200))
    assert ws.receive_json()["type"] == "stt_partial"
    ws.send_json({"type": "capture_end", "capture_id": "read-aloud"})
    assert ws.receive_json()["type"] == "stt_final"
    command = ws.receive_json()
    assert command["type"] == "client_cmd"
    assert command["cmd"] == "play_item"
    assert command["item_id"] == item["id"]
    result = ws.receive_json()
    assert result["type"] == "turn_result"
    assert result["decision"]["provider"] == "lane0"
    assert result["spawned_jobs"] == []
    assert svc.store.get_inbox_item(item["id"])["status"] == "playing"
    response = client.get(command["audio_url"])
    assert response.status_code == 200
    with wave.open(io.BytesIO(response.content), "rb") as wav:
      assert wav.getnframes() > 0


def test_phone_trace_logs_only_approved_metadata(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
  app, _ = _make_test_app(tmp_path)
  caplog.set_level("INFO", logger="uvicorn.error")
  with TestClient(app) as client, client.websocket_connect("/ws/voice") as ws:
    hello = ws.receive_json()
    ws.send_json({
      "type": "phone_trace",
      "events": [
        {"event": "tts_done", "mode": "playing", "capture_id": "cap_123456abcdef", "elapsed_ms": 2000,
         "transcript": "unapproved field", "rtt_ms": "unapproved value"},
        {"event": "unapproved event", "mode": "playing"},
      ],
    })
    ws.send_json({"type": "ping"})
    assert ws.receive_json()["type"] == "pong"

  traces = [json.loads(r.getMessage().removeprefix("phone_trace "))
            for r in caplog.records if r.getMessage().startswith("phone_trace ")]
  assert traces == [{
    "connection": hello["conn_id"], "event": "tts_done", "mode": "playing",
    "capture_id": "cap_123456abcdef", "elapsed_ms": 2000,
  }]


def test_voice_cancel_resolves_pending_confirmation_and_undo_ttl(
  tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
  app, svc = _make_test_app(tmp_path)
  with TestClient(app) as client:
    conf = svc.store.create_confirmation(
      task_name="deploy_staging",
      action={"type": "script", "name": "deploy_staging", "args": {}},
      prompt_text="Running deploy staging in 5 seconds. Say cancel to stop.",
      mode="undo_5s",
      ttl_sec=6.5,
    )
    monkeypatch.setattr(svc.stt, "create_session", lambda: StubSttSession("cancel"))
    with client.websocket_connect("/ws/voice") as ws:
      assert ws.receive_json()["type"] == "hello"
      ws.send_json({"type": "capture_start", "capture_id": "cancel_undo_1"})
      assert ws.receive_json()["type"] == "capture_ack"
      ws.send_bytes(bytes(3200))
      messages = []
      while not messages or messages[-1]["type"] != "turn_result":
        msg = ws.receive()
        if msg.get("text"):
          messages.append(json.loads(msg["text"]))
      final = messages[-1]
      assert final["decision"]["lane"] == "confirm"
      assert final["spoken_reply"] == "Cancelled."
      assert svc.store.get_confirmation(conf["action_id"])["status"] == "cancelled"

    # Also verify offline /clips/upload routes "cancel" to pending confirmation.
    conf2 = svc.store.create_confirmation(
      task_name="send_email",
      action={"type": "script", "name": "external_action_demo", "args": {}},
      prompt_text="Confirm?",
      mode="hard_yn",
      ttl_sec=20.0,
    )
    monkeypatch.setattr(svc.stt, "transcribe_wav_bytes", lambda _wav: StubSttSession("cancel").finalize())
    resp = client.post(
      "/clips/upload",
      json={"capture_id": "cancel_offline_1", "audio_base64": base64.b64encode(_make_wav_bytes()).decode()},
    )
    assert resp.status_code == 200
    assert resp.json()["decision"]["lane"] == "confirm"
    assert svc.store.get_confirmation(conf2["action_id"])["status"] == "cancelled"


def test_stt_control_keyword_waits_for_endpoint_and_settle() -> None:
  from server.stt import SherpaSttSession

  class FakeStream:
    def accept_waveform(self, _sr: int, _samples: Any) -> None:
      pass

  class FakeRecognizer:
    def __init__(self) -> None:
      self.text = "CANCEL"
      self.endpoint = False

    def create_stream(self) -> FakeStream:
      return FakeStream()

    def is_ready(self, _stream: object) -> bool:
      return False

    def decode_stream(self, _stream: object) -> None:
      pass

    def get_result(self, _stream: object) -> str:
      return self.text

    def is_endpoint(self, _stream: object) -> bool:
      return self.endpoint

  rec = FakeRecognizer()
  sess = SherpaSttSession(rec)
  pcm_300ms = bytes(int(16000 * 0.3) * 2)
  # Partial "CANCEL" without endpoint must NOT abort mid-sentence.
  sess.accept_pcm16(pcm_300ms)
  assert sess.detect_control_keyword() == ""
  # Even at an endpoint, wait for settle duration (>= 0.4s since last text change).
  rec.endpoint = True
  assert sess.detect_control_keyword() == ""
  sess.accept_pcm16(pcm_300ms)
  assert sess.detect_control_keyword() == ""
  sess.accept_pcm16(pcm_300ms)
  assert sess.detect_control_keyword() == "cancel"

  # Same guard applies to "SEND IT".
  rec.text = "SEND IT"
  rec.endpoint = False
  sess.accept_pcm16(pcm_300ms)
  assert sess.detect_control_keyword() == ""
  rec.endpoint = True
  sess.accept_pcm16(pcm_300ms)
  assert sess.detect_control_keyword() == ""
  sess.accept_pcm16(pcm_300ms)
  assert sess.detect_control_keyword() == "send_it"


def test_clips_upload_rejects_traversal_and_inflight_duplicates(tmp_path: Path) -> None:
  app, svc = _make_test_app(tmp_path)
  wav_b64 = base64.b64encode(_make_wav_bytes()).decode("ascii")
  with TestClient(app) as client:
    for bad_id in ("../escaped", "nested/file", "..hidden"):
      resp = client.post("/clips/upload", json={"capture_id": bad_id, "text": "time now", "audio_base64": wav_b64})
      assert resp.status_code == 400
    assert not (svc.settings.state_dir / "escaped.wav").exists()

    svc.store.register_capture("inflight_1", source="offline")
    dup = client.post("/clips/upload", json={"capture_id": "inflight_1", "text": "time now"})
    assert dup.status_code == 409


def test_ws_ping_not_blocked_by_slow_router_and_bad_item_id_safe(
  tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
  import asyncio
  from server.router import RouterDecision

  app, svc = _make_test_app(tmp_path)

  async def slow_route(transcript: str, _state: dict[str, Any] | None = None) -> RouterDecision:
    if transcript == "slow":
      await asyncio.sleep(0.4)
      return RouterDecision(lane="direct", spoken_reply="Done.", provider="test")
    return RouterDecision(lane="laneA", actions=[{"type": "client_cmd", "cmd": "play_item", "item_id": "latest"}])

  monkeypatch.setattr(svc.router, "route", slow_route)
  with TestClient(app) as client, client.websocket_connect("/ws/voice") as ws:
    assert ws.receive_json()["type"] == "hello"
    ws.send_json({"type": "capture_text", "capture_id": "slow_1", "text": "slow", "stream_tts": False})
    ws.send_json({"type": "ping", "ts": 42})
    first = ws.receive_json()
    assert first["type"] == "pong" and first["ts"] == 42
    second = ws.receive_json()
    assert second["type"] == "turn_result" and second["spoken_reply"] == "Done."

    # Non-integer item_id must not crash the WebSocket connection.
    ws.send_json({"type": "capture_text", "capture_id": "bad_id_1", "text": "play latest", "stream_tts": False})
    events = []
    while not events or events[-1]["type"] != "turn_result":
      events.append(ws.receive_json())
    assert events[-1]["type"] == "turn_result"


def test_confirm_action_keeps_summary_when_router_reply_empty(
  tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
  from server.router import RouterDecision

  app, svc = _make_test_app(tmp_path)
  conf = svc.store.create_confirmation(
    task_name="deploy_staging",
    action={"type": "script", "name": "deploy_staging", "args": {}},
    prompt_text="Confirm?",
    mode="hard_yn",
    ttl_sec=20.0,
  )

  async def route_empty_reply(_transcript: str, _state: dict[str, Any] | None = None) -> RouterDecision:
    return RouterDecision(
      lane="confirm",
      actions=[{"type": "confirm_action", "action_id": conf["action_id"], "decision": "cancel"}],
      spoken_reply="",
    )

  monkeypatch.setattr(svc.router, "route", route_empty_reply)
  with TestClient(app) as client:
    resp = client.post("/clips/upload", json={"capture_id": "empty_reply_confirm", "text": "no"})
    assert resp.status_code == 200
    assert resp.json()["spoken_reply"] == "Cancelled."


def test_inbox_audio_range_suffix_oob_and_empty_file(tmp_path: Path) -> None:
  app, svc = _make_test_app(tmp_path)
  item = svc.store.create_inbox_item(
    task_name="Range test", headline="Range test", briefing_text="Hello world", full_text="Full."
  )
  empty_wav = tmp_path / "empty.wav"
  empty_wav.write_bytes(b"")
  empty_item = svc.store.create_inbox_item(
    task_name="Empty", headline="Empty", briefing_text="E", full_text="E", audio_path=str(empty_wav)
  )
  with TestClient(app) as client:
    full = client.get(f"/inbox/{item['id']}/audio").content
    suffix = client.get(f"/inbox/{item['id']}/audio", headers={"Range": "bytes=-100"})
    assert suffix.status_code == 206
    assert suffix.headers["content-range"] == f"bytes {len(full) - 100}-{len(full) - 1}/{len(full)}"
    assert suffix.content == full[-100:]

    oob = client.get(f"/inbox/{item['id']}/audio", headers={"Range": f"bytes={len(full) + 10}-"})
    assert oob.status_code == 416
    assert oob.headers["content-range"] == f"bytes */{len(full)}"

    empty_resp = client.get(f"/inbox/{empty_item['id']}/audio", headers={"Range": "bytes=0-10"})
    assert empty_resp.status_code == 416
    assert empty_resp.headers["content-range"] == "bytes */0"


def test_archive_client_cmd_broadcasts_inbox_sync(tmp_path: Path) -> None:
  app, svc = _make_test_app(tmp_path)
  item = svc.store.create_inbox_item(
    task_name="Deploy", headline="Deploy done", briefing_text="Done.", full_text="Done."
  )
  with TestClient(app) as client, client.websocket_connect("/ws/voice") as ws:
    assert ws.receive_json()["type"] == "hello"
    ws.send_json(
      {
        "type": "capture_text",
        "capture_id": "archive_sync_1",
        "text": "archive",
        "phone_state": {"mode": "playing", "current_item_id": item["id"]},
        "stream_tts": False,
      }
    )
    seen = []
    while not seen or seen[-1]["type"] != "turn_result":
      seen.append(ws.receive_json())
    sync_events = [evt for evt in seen if evt["type"] == "inbox_sync"]
    assert len(sync_events) == 1
    assert sync_events[0]["pending_count"] == 0
    assert sync_events[0]["item"]["status"] == "archived"
    assert svc.store.get_inbox_item(item["id"])["status"] == "archived"

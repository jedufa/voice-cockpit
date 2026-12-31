"""Tests for WorkerManager, DeterministicWatchdog stall alerts, and spoken summarization."""

from __future__ import annotations

import time
from pathlib import Path
from typing import Any

from server.config import Settings
from server.state import VoiceStateStore
from server.tts import StreamingTtsEngine
from server.watchdog import DeterministicWatchdog, build_headline, summarize_for_speech
from server.workers import WorkerManager


def test_worker_completion_and_briefing_wav(tmp_path: Path) -> None:
  settings = Settings(state_dir=tmp_path, models_dir=tmp_path / "models", scan_root=tmp_path, worker_stall_sec=10.0)
  settings.ensure_dirs()
  store = VoiceStateStore(settings.db_path)
  # Use fallback TTS (no model in tmp_path) so test runs instantly.
  tts = StreamingTtsEngine(onnx_path=tmp_path / "missing.onnx")
  finished_items: list[dict[str, Any]] = []

  watchdog = DeterministicWatchdog(settings=settings, store=store, tts=tts)

  def fake_runner(job: dict[str, Any], on_progress: Any, is_cancelled: Any) -> tuple[str, str, str]:
    on_progress("Running tests")
    return "complete", "Fixed the login bug and ```python\nprint(1)\n``` all 14 tests pass.", "11111111-2222-3333-4444-555555555555"

  def on_done(job: dict[str, Any], status: str) -> None:
    finished_items.append(watchdog.handle_job_finished_sync(job, status))

  wm = WorkerManager(settings=settings, store=store, custom_runner=fake_runner, on_job_event=on_done)
  wm.submit_job(task_name="Login bug fix", prompt="fix login")

  deadline = time.monotonic() + 3.0
  while time.monotonic() < deadline and not finished_items:
    time.sleep(0.05)

  assert len(finished_items) == 1
  item = finished_items[0]
  assert "Login bug fix" in item["headline"]
  assert "code block omitted" in item["briefing_text"]
  assert Path(item["audio_path"]).is_file()
  assert store.get_context("last_conversation_id") == "11111111-2222-3333-4444-555555555555"


def test_watchdog_stall_detection_prepends_task_name(tmp_path: Path) -> None:
  settings = Settings(state_dir=tmp_path, models_dir=tmp_path / "models", scan_root=tmp_path, worker_stall_sec=5.0)
  settings.ensure_dirs()
  store = VoiceStateStore(settings.db_path)
  tts = StreamingTtsEngine(onnx_path=tmp_path / "missing.onnx")
  watchdog = DeterministicWatchdog(settings=settings, store=store, tts=tts)

  job = store.create_job(job_id="stall1", task_name="Deploy API", prompt="deploy", status="running")
  alerts = watchdog.check_stalls_once(now=job["last_progress_at"] + 12.0)
  assert len(alerts) == 1
  assert alerts[0]["message"].startswith("Deploy API")
  # Second check does not spam duplicate alert.
  assert watchdog.check_stalls_once(now=job["last_progress_at"] + 20.0) == []


def test_summarizer_error_and_needs_input() -> None:
  assert build_headline("Code deploy task", "needs_input").startswith("Code deploy task")
  msg = summarize_for_speech("Code deploy task", "overwrite config file? Yes or no?", "needs_input")
  assert msg.startswith("Code deploy task is asking:")
  err = summarize_for_speech("Nightly build", "", "failed", error="429 quota exceeded")
  assert "Nightly build failed." in err and "quota" in err.lower()


def test_answer_only_job_ignores_needs_input_heuristic(tmp_path: Path, monkeypatch) -> None:
  import json
  import stat
  import textwrap

  fake_codex = tmp_path / "fake_codex.py"
  fake_codex.write_text(
    textwrap.dedent(
      """\
      #!/usr/bin/env python3
      import json, sys
      sys.stdin.read()
      print(json.dumps({"type": "thread.started", "thread_id": "01a2b292-2b82-7ed1-a923-e55c15a5d177"}), flush=True)
      print(json.dumps({"type": "item.completed", "item": {"id": "1", "type": "agent_message", "phase": "final_answer", "text": "Please confirm before deploying or use the [y/N] flag."}}), flush=True)
      print(json.dumps({"type": "turn.completed", "usage": {}}), flush=True)
      """
    ),
    encoding="utf-8",
  )
  fake_codex.chmod(fake_codex.stat().st_mode | stat.S_IXUSR)
  monkeypatch.setenv("VOICE_CODEX_BIN", str(fake_codex))

  settings = Settings(
    state_dir=tmp_path,
    models_dir=tmp_path / "models",
    scan_root=tmp_path,
    answer_fallback_models="",
  )
  settings.ensure_dirs()
  store = VoiceStateStore(settings.db_path)
  done: list[tuple[str, str]] = []
  wm = WorkerManager(settings=settings, store=store, on_job_event=lambda job, status: done.append((job["job_id"], status)))
  job = wm.submit_job(task_name="Deploy guide", prompt="How do I deploy?", backend="codex", answer_only=True)

  deadline = time.monotonic() + 5.0
  while time.monotonic() < deadline and not done:
    time.sleep(0.05)

  assert done == [(job["job_id"], "complete")]

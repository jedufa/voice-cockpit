"""Tests for bin/codex_worker.py and its integration into voice-cockpit WorkerManager, Router, and API."""

from __future__ import annotations

import json
import os
import stat
import subprocess
import sys
import textwrap
import time
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from server.app import AppServices, create_app
from server.config import Settings
from server.correction_log import CorrectionLog
from server.router import FrontDeskRouter
from server.scripts_lane import ScriptContext, ScriptRegistry
from server.state import VoiceStateStore
from server.stt import StreamingSttEngine
from server.tts import StreamingTtsEngine
from server.voice_ws import WORKER_ACKNOWLEDGMENTS
from server.watchdog import DeterministicWatchdog
from server.workers import WorkerManager

REPO_ROOT = Path(__file__).resolve().parents[1]
WRAPPER_PATH = REPO_ROOT / "bin" / "codex_worker.py"
TEST_THREAD_ID = "01a2b292-2b82-7ed1-a923-e55c15a5d177"


def _make_fake_codex(tmp_path: Path) -> Path:
  """Create a deterministic fake `codex` CLI executable for unit/integration tests."""
  script = tmp_path / "fake_codex.py"
  script.write_text(
    textwrap.dedent(
      f"""\
      #!/usr/bin/env python3
      import json
      import os
      import sys
      import time
      from pathlib import Path

      args = sys.argv[1:]
      if args == ["--version"]:
        print("codex-cli 0.179.0-fake")
        sys.exit(0)
      if args == ["login", "status"]:
        print("Logged in using ChatGPT")
        sys.exit(0)

      log_file = os.environ.get("FAKE_CODEX_LOG", "")
      prompt_stdin = sys.stdin.read()

      out_last_file = ""
      for idx, tok in enumerate(args):
        if tok == "-o" and idx + 1 < len(args):
          out_last_file = args[idx + 1]

      if log_file:
        with open(log_file, "a", encoding="utf-8") as fh:
          fh.write(json.dumps({{"argv": args, "stdin": prompt_stdin, "cwd": os.getcwd()}}) + "\\n")

      mode = os.environ.get("FAKE_CODEX_MODE", "success")

      # Always emit noisy optional MCP warnings on stderr to verify isolation.
      sys.stderr.write(
        '2026-12-26T13:37:33Z  WARN codex_mcp_startup: MCP server unavailable server_name="runpod"\\n'
      )
      sys.stderr.write(
        '2026-12-26T13:37:33Z ERROR rmcp::transport::worker: worker quit with fatal: Transport channel closed\\n'
      )
      sys.stderr.flush()

      if mode == "sleep":
        print(json.dumps({{"type": "thread.started", "thread_id": "{TEST_THREAD_ID}"}}), flush=True)
        print(json.dumps({{"type": "turn.started"}}), flush=True)
        time.sleep(30)
        sys.exit(0)

      if mode == "rate_limit":
        print(json.dumps({{"type": "thread.started", "thread_id": "{TEST_THREAD_ID}"}}), flush=True)
        print(json.dumps({{"type": "turn.failed", "error": {{"message": "429 Too Many Requests: quota exceeded"}}}}), flush=True)
        sys.exit(1)

      if mode == "needs_input":
        print(json.dumps({{"type": "thread.started", "thread_id": "{TEST_THREAD_ID}"}}), flush=True)
        print(json.dumps({{"type": "item.completed", "item": {{"id": "item_1", "type": "agent_message", "text": "NEEDS_INPUT: overwrite production config? [y/N]", "phase": "final_answer"}}}}), flush=True)
        print(json.dumps({{"type": "turn.completed", "usage": {{"output_tokens": 12}}}}), flush=True)
        sys.exit(0)

      if mode == "last_file_only":
        print(json.dumps({{"type": "thread.started", "thread_id": "{TEST_THREAD_ID}"}}), flush=True)
        if out_last_file:
          Path(out_last_file).write_text("Fallback message from -o file.", encoding="utf-8")
        print(json.dumps({{"type": "turn.completed", "usage": {{"output_tokens": 9}}}}), flush=True)
        sys.exit(0)

      # Default success mode: emit thread, tool call, command execution, agent message, usage.
      print(json.dumps({{"type": "thread.started", "thread_id": "{TEST_THREAD_ID}"}}), flush=True)
      print(json.dumps({{"type": "turn.started"}}), flush=True)
      print(json.dumps({{"type": "item.started", "item": {{"id": "item_0", "type": "command_execution", "command": "/bin/bash -lc 'pytest -q'", "status": "in_progress"}}}}), flush=True)
      print(json.dumps({{"type": "item.completed", "item": {{"id": "item_0", "type": "command_execution", "command": "/bin/bash -lc 'pytest -q'", "exit_code": 0, "status": "completed"}}}}), flush=True)
      is_resume = len(args) >= 2 and args[0] == "exec" and args[1] == "resume"
      reply = f"Resumed reply for: {{prompt_stdin.strip()}}" if is_resume else f"Completed task: {{prompt_stdin.strip()}}"
      if out_last_file:
        Path(out_last_file).write_text(reply, encoding="utf-8")
      print(json.dumps({{"type": "item.completed", "item": {{"id": "item_1", "type": "agent_message", "text": reply, "phase": "final_answer"}}}}), flush=True)
      print(json.dumps({{"type": "turn.completed", "usage": {{"input_tokens": 120, "output_tokens": 24}}}}), flush=True)
      sys.exit(0)
      """
    ),
    encoding="utf-8",
  )
  script.chmod(script.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
  return script


def test_wrapper_stream_json_resume_and_model_sanitization(tmp_path: Path) -> None:
  fake_codex = _make_fake_codex(tmp_path)
  log_file = tmp_path / "invocations.jsonl"
  env = {**os.environ, "FAKE_CODEX_LOG": str(log_file), "VOICE_CODEX_MODEL": ""}

  # 1. Fresh run with non-Codex model name (should be stripped) + multiline flag-like prompt.
  proc = subprocess.run(
    [
      sys.executable,
      str(WRAPPER_PATH),
      "--codex-bin",
      str(fake_codex),
      "--cwd",
      str(tmp_path),
      "--model",
      "gemini-4-neon-high",
      "--sandbox",
      "workspace-write",
      "--output-format",
      "stream-json",
      "--prompt",
      "-",
    ],
    input="--weird-flag\nRefactor auth module",
    text=True,
    capture_output=True,
    env=env,
    check=False,
  )
  assert proc.returncode == 0
  events = [json.loads(line) for line in proc.stdout.splitlines() if line.strip()]
  assert events[0]["event"] == "init"
  assert events[0]["model"] == "(config-default)"
  assert any(e.get("event") == "session" and e.get("conversation_id") == TEST_THREAD_ID for e in events)
  assert any(
    e.get("event") == "step_update"
    and e["step_update"]["step_type"] == "tool"
    and "pytest -q" in e["step_update"]["tool_name"]
    for e in events
  )
  final_evt = events[-1]
  assert final_evt["event"] == "result"
  assert final_evt["result"]["status"] == "SUCCESS"
  assert "Refactor auth module" in final_evt["result"]["response"]
  assert "codex_mcp_startup" not in final_evt["result"]["response"]

  # 2. Resume run via --conversation <uuid> (must invoke `exec resume` without -C or -s).
  proc_resume = subprocess.run(
    [
      sys.executable,
      str(WRAPPER_PATH),
      "--codex-bin",
      str(fake_codex),
      "--cwd",
      str(tmp_path),
      "--model",
      "gpt-6-luna",
      "--sandbox",
      "workspace-write",
      "--conversation",
      TEST_THREAD_ID,
      "--output-format",
      "json",
      "--prompt",
      "Add unit tests too",
    ],
    text=True,
    capture_output=True,
    env=env,
    check=False,
  )
  assert proc_resume.returncode == 0
  res_json = json.loads(proc_resume.stdout)
  assert res_json["status"] == "SUCCESS"
  assert res_json["conversation_id"] == TEST_THREAD_ID
  assert "Resumed reply for: Add unit tests too" in res_json["response"]

  # 3. Resume-last (must omit positional "-" after --last).
  proc_last = subprocess.run(
    [
      sys.executable,
      str(WRAPPER_PATH),
      "--codex-bin",
      str(fake_codex),
      "--resume-last",
      "--output-format",
      "text",
      "--prompt",
      "Check status",
    ],
    text=True,
    capture_output=True,
    env=env,
    check=False,
  )
  assert proc_last.returncode == 0
  assert "Resumed reply for: Check status" in proc_last.stdout

  calls = [json.loads(line) for line in log_file.read_text(encoding="utf-8").splitlines()]
  assert calls[0]["argv"][:2] == ["exec", "--json"]
  assert "-m" not in calls[0]["argv"]  # gemini-4-neon-high sanitized out
  assert "-s" in calls[0]["argv"] and "workspace-write" in calls[0]["argv"]

  assert calls[1]["argv"][:3] == ["exec", "resume", "--json"]
  assert "-C" not in calls[1]["argv"]
  assert "-s" not in calls[1]["argv"]
  assert "-m" in calls[1]["argv"] and "gpt-6-luna" in calls[1]["argv"]
  assert calls[1]["argv"][-2:] == [TEST_THREAD_ID, "-"]

  assert calls[2]["argv"][:3] == ["exec", "resume", "--json"]
  assert calls[2]["argv"][-1] == "--last"


def test_wrapper_error_needs_input_fallback_and_timeout(tmp_path: Path) -> None:
  fake_codex = _make_fake_codex(tmp_path)

  # Rate limit error classification.
  p_rl = subprocess.run(
    [sys.executable, str(WRAPPER_PATH), "--codex-bin", str(fake_codex), "--output-format", "json", "test"],
    text=True,
    capture_output=True,
    env={**os.environ, "FAKE_CODEX_MODE": "rate_limit"},
    check=False,
  )
  assert p_rl.returncode == 1
  rl_obj = json.loads(p_rl.stdout)
  assert rl_obj["status"] == "ERROR"
  assert "Rate limit or auth issue" in rl_obj["error"]

  # NEEDS_INPUT detection.
  p_ni = subprocess.run(
    [sys.executable, str(WRAPPER_PATH), "--codex-bin", str(fake_codex), "--output-format", "json", "test"],
    text=True,
    capture_output=True,
    env={**os.environ, "FAKE_CODEX_MODE": "needs_input"},
    check=False,
  )
  assert p_ni.returncode == 0
  assert json.loads(p_ni.stdout)["status"] == "NEEDS_INPUT"

  # Fallback to -o last-message file when agent_message event is absent.
  p_fb = subprocess.run(
    [sys.executable, str(WRAPPER_PATH), "--codex-bin", str(fake_codex), "--output-format", "json", "test"],
    text=True,
    capture_output=True,
    env={**os.environ, "FAKE_CODEX_MODE": "last_file_only"},
    check=False,
  )
  assert p_fb.returncode == 0
  assert json.loads(p_fb.stdout)["response"] == "Fallback message from -o file."

  # Hard timeout kills hanging subprocess cleanly.
  p_to = subprocess.run(
    [
      sys.executable,
      str(WRAPPER_PATH),
      "--codex-bin",
      str(fake_codex),
      "--timeout",
      "5",
      "--output-format",
      "json",
      "hang",
    ],
    text=True,
    capture_output=True,
    env={**os.environ, "FAKE_CODEX_MODE": "sleep"},
    timeout=15,
    check=False,
  )
  assert p_to.returncode == 124
  assert "timed out" in json.loads(p_to.stdout)["error"].lower()


def test_worker_manager_codex_lifecycle_and_resume(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
  fake_codex = _make_fake_codex(tmp_path)
  monkeypatch.setenv("VOICE_CODEX_BIN", str(fake_codex))
  monkeypatch.delenv("VOICE_CODEX_MODEL", raising=False)

  settings = Settings(
    state_dir=tmp_path / "state",
    models_dir=tmp_path / "models",
    scan_root=tmp_path,
    worker_timeout_sec=60.0,
    codex_worker_wrapper=str(WRAPPER_PATH),
  )
  settings.ensure_dirs()
  store = VoiceStateStore(settings.db_path)
  tts = StreamingTtsEngine(onnx_path=tmp_path / "missing.onnx")
  watchdog = DeterministicWatchdog(settings=settings, store=store, tts=tts)
  finished: list[dict[str, Any]] = []

  wm = WorkerManager(
    settings=settings,
    store=store,
    on_job_event=lambda job, status: finished.append(watchdog.handle_job_finished_sync(job, status)),
  )

  # Submit a Codex job with the configured Codex default rather than the agy model.
  job1 = wm.submit_job(task_name="Complex refactor", prompt="Refactor payment flow", backend="codex")
  assert job1["backend"] == "codex"
  assert job1["model_id"] == "gpt-6.1-sol"

  deadline = time.monotonic() + 10.0
  while time.monotonic() < deadline and len(finished) < 1:
    time.sleep(0.05)

  assert len(finished) == 1
  done1 = store.get_job(job1["job_id"])
  assert done1 is not None
  assert done1["status"] == "complete"
  assert done1["conversation_id"] == TEST_THREAD_ID
  assert "Completed task: Refactor payment flow" in done1["output_text"]
  assert "codex_mcp_startup" not in done1["output_text"]
  assert store.get_context("last_codex_conversation_id") == TEST_THREAD_ID

  # Overwrite global last_conversation_id with an unrelated agy UUID, then verify Codex resume_last still picks Codex's thread!
  store.set_context("last_conversation_id", "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee")
  job2 = wm.submit_job(
    task_name="Complex refactor follow-up",
    prompt="Now add edge-case tests",
    backend="codex",
    resume_last=True,
  )
  assert job2["conversation_id"] == TEST_THREAD_ID

  deadline = time.monotonic() + 10.0
  while time.monotonic() < deadline and len(finished) < 2:
    time.sleep(0.05)

  assert len(finished) == 2
  done2 = store.get_job(job2["job_id"])
  assert done2 is not None
  assert done2["status"] == "complete"
  assert "Resumed reply for: Now add edge-case tests" in done2["output_text"]


def test_unanswered_voice_request_reaches_read_only_codex_and_inbox(
  tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
  monkeypatch.setenv("VOICE_CODEX_BIN", str(_make_fake_codex(tmp_path)))
  argv_log = tmp_path / "answer.argv"
  monkeypatch.setenv("FAKE_CODEX_LOG", str(argv_log))
  settings = Settings(
    state_dir=tmp_path / "state",
    models_dir=tmp_path / "models",
    artifacts_dir=tmp_path / "artifacts",
    scan_root=tmp_path,
    router_provider="heuristic",
    default_worker_backend="agy",
    codex_sandbox="workspace-write",
    codex_worker_wrapper=str(WRAPPER_PATH),
  )
  svc = AppServices(
    settings,
    stt=StreamingSttEngine(model_dir=tmp_path / "missing"),
    tts=StreamingTtsEngine(onnx_path=tmp_path / "missing.onnx"),
  )
  svc.store.set_context("last_codex_conversation_id", TEST_THREAD_ID)
  svc.store.set_context("last_repo_root", str(tmp_path))
  question = "Give a worked example of Simpson's paradox"
  with TestClient(create_app(settings, services=svc)) as client, client.websocket_connect("/ws/voice") as ws:
    assert ws.receive_json()["type"] == "hello"
    ws.send_json({"type": "capture_text", "capture_id": "deep-answer", "text": question, "stream_tts": False})
    received = {}
    while not {"worker_started", "turn_result", "inbox_sync"}.issubset(received):
      msg = ws.receive_json()
      received[msg["type"]] = msg
    jid = received["worker_started"]["job_id"]
    result = received["turn_result"]
    assert result["spawned_jobs"][0]["job_id"] == jid
    assert result["spoken_reply"] in WORKER_ACKNOWLEDGMENTS
    item = received["inbox_sync"]["item"]
    assert item["headline"] == f"{item['task_name']} ready. Read it?"
    assert item["task_name"] in item["briefing_text"]
    job = svc.store.get_job(jid)
    assert job and job["backend"] == "codex" and job["answer_only"] and job["status"] == "complete"
    assert job["prompt"] == question and not job["conversation_id"]
    assert svc.store.get_context("last_codex_conversation_id") == TEST_THREAD_ID
    assert svc.store.get_context("last_repo_root") == str(tmp_path)
    call = json.loads(argv_log.read_text().splitlines()[0])
    assert call["argv"][call["argv"].index("-s") + 1] == "read-only"
    assert "--ephemeral" in call["argv"] and "resume" not in call["argv"]
    assert question in call["stdin"]
    assert "Topic: <concise descriptive title>" in call["stdin"]


def test_worker_manager_codex_cancel(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
  fake_codex = _make_fake_codex(tmp_path)
  monkeypatch.setenv("VOICE_CODEX_BIN", str(fake_codex))
  monkeypatch.setenv("FAKE_CODEX_MODE", "sleep")

  settings = Settings(
    state_dir=tmp_path / "state",
    models_dir=tmp_path / "models",
    scan_root=tmp_path,
    codex_worker_wrapper=str(WRAPPER_PATH),
  )
  settings.ensure_dirs()
  store = VoiceStateStore(settings.db_path)
  events: list[tuple[str, str]] = []
  wm = WorkerManager(
    settings=settings,
    store=store,
    on_job_event=lambda job, status: events.append((job["job_id"], status)),
  )

  job = wm.submit_job(task_name="Long task", prompt="Do long work", backend="codex")
  time.sleep(0.4)
  assert wm.cancel_job(job["job_id"]) is True

  deadline = time.monotonic() + 8.0
  while time.monotonic() < deadline and not events:
    time.sleep(0.05)

  assert events == [(job["job_id"], "cancelled")]


@pytest.mark.asyncio
async def test_router_and_api_codex_backend_selection(tmp_path: Path) -> None:
  settings = Settings(
    state_dir=tmp_path / "state",
    models_dir=tmp_path / "models",
    artifacts_dir=tmp_path / "artifacts",
    scan_root=tmp_path,
    router_provider="heuristic",
  )
  store = VoiceStateStore(settings.db_path)
  cl = CorrectionLog(
    vocab_path=settings.vocab_path,
    rules_path=settings.rules_path,
    history_path=settings.corrections_history_path,
    scan_root=tmp_path,
  )
  scripts = ScriptRegistry(
    ScriptContext(
      store=store,
      scan_root=tmp_path,
      started_at=time.time() - 60,
      active_workers_count=lambda: 0,
    )
  )
  router = FrontDeskRouter(settings=settings, store=store, correction_log=cl, scripts=scripts)
  decision = await router.route("Use Codex to audit the database migrations", {"mode": "idle"})
  assert decision.lane == "laneC"
  assert decision.actions[0]["type"] == "spawn_worker"
  assert decision.actions[0]["backend"] == "codex"

  # Verify VoiceWsHub forwards backend="codex" and /health exposes codex_wrapper_available.
  captured_backends: list[str] = []

  def fake_worker(job: dict[str, Any], on_progress: Any, is_cancelled: Any) -> tuple[str, str, str]:
    captured_backends.append(str(job.get("backend") or ""))
    return "complete", "Codex audit done.", TEST_THREAD_ID

  svc = AppServices(
    settings,
    stt=StreamingSttEngine(model_dir=tmp_path / "no_stt"),
    tts=StreamingTtsEngine(onnx_path=tmp_path / "no_tts.onnx"),
    worker_runner=fake_worker,
  )
  app = create_app(settings, services=svc)
  with TestClient(app) as client:
    h = client.get("/health").json()
    assert h["codex_wrapper_available"] is True
    resp = client.post(
      "/clips/upload",
      json={"capture_id": "codex_route_1", "text": "Use Codex to audit the database migrations"},
    ).json()
    assert resp["spawned_jobs"][0]["backend"] == "codex"
    deadline = time.monotonic() + 3.0
    while time.monotonic() < deadline and not captured_backends:
      time.sleep(0.05)
    assert captured_backends == ["codex"]

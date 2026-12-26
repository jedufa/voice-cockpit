"""Tests for new easy Lane B scripts: email, mail_status, active_repos, recent_commits, services, disk_and_gpu, quota, worker_status."""

from __future__ import annotations

import json
import subprocess
import time
from pathlib import Path
from typing import Any

import pytest

from server.config import Settings
from server.scripts_lane import ScriptContext, ScriptRegistry
from server.state import VoiceStateStore
from server.stt import StreamingSttEngine
from server.tts import StreamingTtsEngine
from server.app import AppServices, create_app
from fastapi.testclient import TestClient


TEST_RECIPIENT = "owner@example.com"


def _make_scripts(tmp_path: Path) -> tuple[ScriptRegistry, VoiceStateStore]:
  store = VoiceStateStore(tmp_path / "state.sqlite3")
  ctx = ScriptContext(
    store=store,
    scan_root=tmp_path / "home",
    started_at=time.time() - 120,
    active_workers_count=lambda: 0,
  )
  ctx.scan_root.mkdir(parents=True, exist_ok=True)
  return ScriptRegistry(ctx), store


def _init_git_repo(repo_dir: Path, commit_msg: str) -> None:
  repo_dir.mkdir(parents=True, exist_ok=True)
  subprocess.run(["git", "-C", str(repo_dir), "init", "-b", "main"], check=True, capture_output=True)
  subprocess.run(["git", "-C", str(repo_dir), "config", "user.email", "t@example.com"], check=True)
  subprocess.run(["git", "-C", str(repo_dir), "config", "user.name", "Test"], check=True)
  (repo_dir / "README.md").write_text("hello\n", encoding="utf-8")
  subprocess.run(["git", "-C", str(repo_dir), "add", "README.md"], check=True)
  subprocess.run(["git", "-C", str(repo_dir), "commit", "-m", commit_msg], check=True, capture_output=True)


def test_active_repos_and_recent_commits(tmp_path: Path) -> None:
  scripts, _ = _make_scripts(tmp_path)
  repo_a = tmp_path / "home" / "alpha-app"
  repo_b = tmp_path / "home" / "beta-dirty"
  _init_git_repo(repo_a, "initial alpha")
  _init_git_repo(repo_b, "initial beta")
  (repo_b / "wip.txt").write_text("dirty\n", encoding="utf-8")

  res = scripts.execute("active_repos", {})
  assert res.ok is True
  assert "beta-dirty" in res.summary
  assert res.details["repos"][0]["repo"] == "beta-dirty"

  commits = scripts.execute("recent_commits", {"repo": "alpha-app", "limit": 3})
  assert commits.ok is True
  assert "initial alpha" in commits.summary


def test_worker_status_and_disk_and_gpu(tmp_path: Path) -> None:
  scripts, store = _make_scripts(tmp_path)
  empty = scripts.execute("worker_status", {})
  assert empty.ok is True and "No workers running" in empty.summary

  store.create_job(job_id="w1", task_name="Nightly check", prompt="run check", status="running")
  running = scripts.execute("worker_status", {})
  assert "Nightly check" in running.summary

  dg = scripts.execute("disk_and_gpu", {})
  assert dg.ok is True
  assert "free on root" in dg.summary


def test_running_services_and_agy_quota_mocked(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
  scripts, _ = _make_scripts(tmp_path)

  def fake_run(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
    if cmd[0] == "systemctl":
      out = (
        "voice-cockpit.service loaded active running Voice Cockpit\n"
        "agy-mobile.service loaded active running AGY Mobile\n"
        "voice-cockpit-example.service loaded failed failed Broken\n"
      )
      return subprocess.CompletedProcess(cmd, 0, stdout=out, stderr="")
    if cmd[0] == "agy":
      payload = {
        "status": "SUCCESS",
        "command": {
          "data": {
            "groups": [
              {"name": "Gemini", "buckets": [{"remaining_fraction": 0.72}]},
              {"name": "Claude", "buckets": [{"remaining_fraction": 0.45}]},
            ]
          }
        },
      }
      return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps(payload), stderr="")
    return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

  monkeypatch.setattr(subprocess, "run", fake_run)
  svc_res = scripts.execute("running_services", {})
  assert svc_res.ok is True
  assert "2 project services active" in svc_res.summary
  assert "voice-cockpit-example is failed" in svc_res.summary

  q_res = scripts.execute("agy_quota", {})
  assert q_res.ok is True
  assert "Gemini 72 percent left" in q_res.summary


def test_mail_status_and_send_email_mocked(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
  scripts, store = _make_scripts(tmp_path)
  store.create_inbox_item(
    task_name="Gen 23 report",
    headline="Gen 23 ready",
    briefing_text="Short summary.",
    full_text="Full report body here.",
  )
  fake_bin = tmp_path / "fake_send_mail.py"
  captured_args: list[str] = []
  fake_bin.write_text("#!/usr/bin/env python3\nimport json; print(json.dumps({'ok': True, 'dry_run': False}))\n", encoding="utf-8")
  fake_bin.chmod(0o755)
  monkeypatch.setenv("VOICE_SEND_MAIL_BIN", str(fake_bin))
  monkeypatch.setenv("VOICE_OWNER_EMAIL", TEST_RECIPIENT)

  monkeypatch.setattr(
    "server.scripts_lane._fetch_mail_status",
    lambda: {
      "provider": "proton",
      "host": "smtp.protonmail.ch",
      "port": 587,
      "configured": True,
      "auth_configured": True,
      "dry_run": False,
      "from": "sender@example.com",
    },
  )

  st_res = scripts.execute("mail_status", {})
  assert st_res.ok is True
  assert "Proton SMTP" in st_res.summary

  real_run = subprocess.run

  def capture_run(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
    captured_args.extend(cmd)
    return real_run(cmd, **kwargs)

  monkeypatch.setattr(subprocess, "run", capture_run)
  send_res = scripts.execute("send_email", {"to": "myself", "use_last_inbox": True})
  assert send_res.ok is True
  assert TEST_RECIPIENT in send_res.summary
  assert TEST_RECIPIENT in captured_args
  assert "Full report body here." in captured_args


def test_send_email_hard_yn_prompt_and_lane0_routes(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
  monkeypatch.setenv("VOICE_OWNER_EMAIL", TEST_RECIPIENT)
  settings = Settings(
    state_dir=tmp_path / "state",
    models_dir=tmp_path / "models",
    artifacts_dir=tmp_path / "artifacts",
    scan_root=tmp_path,
    router_provider="heuristic",
  )
  svc = AppServices(
    settings,
    stt=StreamingSttEngine(model_dir=tmp_path / "no_stt"),
    tts=StreamingTtsEngine(onnx_path=tmp_path / "no_tts.onnx"),
  )
  app = create_app(settings, services=svc)
  with TestClient(app) as client:
    with client.websocket_connect("/ws/voice") as ws:
      ws.receive_json()
      ws.send_json(
        {
          "type": "capture_text",
          "capture_id": "cap_mail_1",
          "text": "email myself the last report",
          "phone_state": {"mode": "idle", "headset_connected": True},
        }
      )
      got_prompt = ""
      for _ in range(25):
        msg = ws.receive()
        if "text" in msg and msg["text"]:
          obj = json.loads(msg["text"])
          if obj.get("type") == "confirm_prompt":
            got_prompt = obj["prompt_text"]
          if obj.get("type") == "turn_result":
            break
      assert got_prompt == f"Send email to {TEST_RECIPIENT} with subject Voice Cockpit Update? Yes or no."

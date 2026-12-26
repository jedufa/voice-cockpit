"""End-to-end test for bin/replay_cli.py against an ephemeral live uvicorn server."""

from __future__ import annotations

import socket
import subprocess
import sys
import threading
import time
from pathlib import Path

import uvicorn

from server.app import AppServices, create_app
from server.config import REPO_ROOT, Settings
from server.stt import StreamingSttEngine
from server.tts import StreamingTtsEngine


def _free_port() -> int:
  with socket.socket() as s:
    s.bind(("127.0.0.1", 0))
    return int(s.getsockname()[1])


def test_replay_cli_against_live_ws(tmp_path: Path) -> None:
  port = _free_port()
  settings = Settings(
    host="127.0.0.1",
    port=port,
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
  uv_server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error"))
  t = threading.Thread(target=uv_server.run, daemon=True)
  t.start()

  deadline = time.monotonic() + 5.0
  while time.monotonic() < deadline and not uv_server.started:
    time.sleep(0.05)
  assert uv_server.started

  try:
    cp = subprocess.run(
      [
        sys.executable,
        str(REPO_ROOT / "bin" / "replay_cli.py"),
        "--url",
        f"ws://127.0.0.1:{port}/ws/voice",
        "--text",
        "What is the server status?",
        "--json",
      ],
      capture_output=True,
      text=True,
      timeout=10,
      check=False,
    )
    assert cp.returncode == 0, cp.stderr
    assert "Server is healthy" in cp.stdout
    assert '"tts_audio_bytes":' in cp.stdout
  finally:
    uv_server.should_exit = True
    t.join(timeout=5)

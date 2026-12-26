"""Tests for Lane 0 fast-path, compound commands, Safety Gate, and zero-GPU Ollama router payload."""

from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Any

import httpx
import pytest

from server.config import Settings
from server.correction_log import CorrectionLog
from server.router import FrontDeskRouter
from server.scripts_lane import ScriptContext, ScriptRegistry
from server.state import VoiceStateStore


def _make_router(tmp_path: Path, provider: str = "heuristic") -> tuple[FrontDeskRouter, VoiceStateStore, CorrectionLog, ScriptRegistry]:
  settings = Settings(
    state_dir=tmp_path,
    scan_root=tmp_path,
    router_provider=provider,
    router_ollama_url="http://127.0.0.1:11434",
    router_model="qwen3.5:4b-q4_K_M",
    router_timeout_s=1.0,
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
      started_at=time.time() - 120,
      active_workers_count=lambda: 0,
    )
  )
  router = FrontDeskRouter(settings=settings, store=store, correction_log=cl, scripts=scripts)
  return router, store, cl, scripts


@pytest.mark.asyncio
async def test_lane0_fast_path_commands(tmp_path: Path) -> None:
  router, store, _, _ = _make_router(tmp_path, provider="heuristic")
  item = store.create_inbox_item(
    task_name="Alex email", headline="Alex email ready", briefing_text="Summary.", full_text="Full."
  )

  d_rewind = await router.route("rewind 45 seconds", {"mode": "playing", "current_item_id": item["id"]})
  assert d_rewind.provider == "lane0"
  assert d_rewind.lane == "laneA"
  assert d_rewind.actions[0]["cmd"] == "seek"
  assert d_rewind.actions[0]["delta_sec"] == -45
  assert d_rewind.router_ms < 50

  d_yes = await router.route("yes", {"mode": "reply_window", "announced_item_id": item["id"]})
  assert d_yes.provider == "lane0"
  assert d_yes.actions[0]["cmd"] == "play_item"
  assert d_yes.actions[0]["item_id"] == item["id"]

  d_shut = await router.route("keep listening", {"mode": "shutdown_prompt"})
  assert d_shut.actions[0]["cmd"] == "extend_session"

  d_corr = await router.route("No, next time always summarize in two sentences", {"mode": "idle"})
  assert d_corr.lane == "correction"
  assert d_corr.actions[0]["type"] == "record_correction"


@pytest.mark.asyncio
async def test_compound_utterance_and_confirmation(tmp_path: Path) -> None:
  router, store, _, _ = _make_router(tmp_path, provider="heuristic")
  item = store.create_inbox_item(
    task_name="Deploy", headline="Deploy done", briefing_text="Done.", full_text="Done."
  )

  d = await router.route(
    "Archive this and tell my coding agent to fix the login bug",
    {"mode": "playing", "current_item_id": item["id"]},
  )
  types = [a["type"] for a in d.actions]
  assert "client_cmd" in types
  assert "spawn_worker" in types
  assert d.actions[0]["cmd"] == "archive"

  conf = store.create_confirmation(
    task_name="external_action_demo",
    action={"type": "script", "name": "external_action_demo", "args": {}},
    prompt_text="Confirm?",
    mode="hard_yn",
    ttl_sec=20.0,
  )
  d_confirm = await router.route("yes go ahead", {"mode": "idle"})
  assert d_confirm.lane == "confirm"
  assert d_confirm.actions[0]["action_id"] == conf["action_id"]
  assert d_confirm.actions[0]["decision"] == "confirm"


@pytest.mark.asyncio
async def test_ollama_zero_gpu_payload_and_fallback(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
  router, _, _, _ = _make_router(tmp_path, provider="ollama")
  captured: dict[str, Any] = {}

  class FakeResp:
    status_code = 200

    def json(self) -> dict[str, Any]:
      return {
        "message": {
          "content": json.dumps(
            {
              "lane": "laneB",
              "actions": [{"type": "script", "name": "time_check", "args": {}}],
              "spoken_reply": "",
              "cue": "",
            }
          )
        }
      }

  class FakeClient:
    def __init__(self, *args: Any, **kwargs: Any) -> None:
      pass

    async def __aenter__(self) -> "FakeClient":
      return self

    async def __aexit__(self, *args: Any) -> None:
      return None

    async def post(self, url: str, json: dict[str, Any]) -> FakeResp:
      captured["url"] = url
      captured["payload"] = json
      return FakeResp()

  monkeypatch.setattr(httpx, "AsyncClient", FakeClient)
  d = await router.route("could you please check the clock for me", {"mode": "idle"})
  assert d.provider.startswith("ollama:")
  assert d.actions[0]["name"] == "time_check"
  assert captured["payload"]["think"] is False
  assert captured["payload"]["format"] == "json"
  assert captured["payload"]["options"]["num_gpu"] == 0

  # Verify timeout/error falls back cleanly to heuristic router.
  class BrokenClient(FakeClient):
    async def post(self, url: str, json: dict[str, Any]) -> FakeResp:
      raise httpx.ReadTimeout("timeout")

  monkeypatch.setattr(httpx, "AsyncClient", BrokenClient)
  d_fb = await router.route("build a dark mode toggle for the dashboard", {"mode": "idle"})
  assert d_fb.provider == "heuristic"
  assert d_fb.lane == "laneC"


@pytest.mark.asyncio
async def test_default_settings_use_agy_helium() -> None:
  cfg = Settings()
  assert cfg.router_provider == "agy_helium"
  assert cfg.router_model == "gemini-helium-low"
  assert cfg.router_timeout_s == 6.0


@pytest.mark.asyncio
async def test_helium_router_direct_laneB_compound_and_fallback(tmp_path: Path) -> None:
  responses: list[str | None] = []
  prompts: list[str] = []

  class FakeHelium:
    is_warm = True

    def warm_start(self) -> None:
      pass

    def close(self) -> None:
      pass

    async def route_prompt(self, prompt_text: str, timeout_s: float) -> str | None:
      prompts.append(prompt_text)
      return responses.pop(0) if responses else None

  settings = Settings(
    state_dir=tmp_path,
    scan_root=tmp_path,
    router_provider="agy_helium",
    router_model="gemini-helium-low",
    router_timeout_s=6.0,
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
  router = FrontDeskRouter(
    settings=settings,
    store=store,
    correction_log=cl,
    scripts=scripts,
    helium_client=FakeHelium(),  # type: ignore[arg-type]
  )

  # 1. Direct conversational reply (empty actions accepted!)
  responses.append(
    json.dumps({"lane": "direct", "actions": [], "spoken_reply": "Yes, I am here and listening.", "cue": ""})
  )
  d_direct = await router.route("Hey, is anyone there?", {"mode": "idle"})
  assert d_direct.provider == "agy_helium:gemini-helium-low"
  assert d_direct.lane == "direct"
  assert d_direct.actions == []
  assert "listening" in d_direct.spoken_reply
  assert "Do NOT call any tools" in prompts[0]

  # 2. Lane B script routing
  responses.append(
    json.dumps(
      {
        "lane": "laneB",
        "actions": [{"type": "script", "name": "git_status_all", "args": {}}],
        "spoken_reply": "",
        "cue": "",
      }
    )
  )
  d_b = await router.route("check which repos are dirty", {"mode": "idle"})
  assert d_b.lane == "laneB"
  assert d_b.actions[0]["name"] == "git_status_all"

  # 3. Compound Lane A + Lane C routing
  responses.append(
    json.dumps(
      {
        "lane": "laneC",
        "actions": [
          {"type": "client_cmd", "cmd": "archive", "item_id": 4},
          {"type": "spawn_worker", "task_name": "Fix auth", "prompt": "Fix the login bug", "repo": "", "resume_last": False},
        ],
        "spoken_reply": "",
        "cue": "rising_chime",
      }
    )
  )
  d_comp = await router.route("Archive item 4 and fix the login bug", {"mode": "playing", "current_item_id": 4})
  assert d_comp.lane == "laneC"
  assert [a["type"] for a in d_comp.actions] == ["client_cmd", "spawn_worker"]

  # 4. Fallback to heuristic when Helium returns None
  responses.append(None)
  d_fb = await router.route("build a new chart component", {"mode": "idle"})
  assert d_fb.provider == "heuristic"
  assert d_fb.lane == "laneC"

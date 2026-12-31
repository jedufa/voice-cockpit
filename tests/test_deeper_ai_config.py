"""Selection persistence and routing across the combined AGY/Codex catalogue."""

import threading

import pytest

from server.config import Settings
from server.deeper_ai_config import get_deeper_ai_config, parse_model_selection, save_deeper_ai_config
from server.state import VoiceStateStore
from server.workers import WorkerManager


@pytest.mark.parametrize("selection, backend, model, effort", [
  ("codex:gpt-6.1-sol:xhigh", "codex", "gpt-6.1-sol", "xhigh"),
  ("claude-opus-5-5-medium", "agy", "claude-opus-5-5-medium", ""),
  ("gemini-helium-low", "agy", "gemini-helium-low", ""),
])
def test_saved_selection_routes_and_snapshots_new_answer_jobs(tmp_path, selection, backend, model, effort):
  settings = Settings(state_dir=tmp_path, scan_root=tmp_path)
  store = VoiceStateStore(settings.db_path)
  save_deeper_ai_config(store, model_id=selection)
  captured = []
  finished = threading.Event()

  def runner(job, progress, cancelled):
    captured.append(job)
    return "complete", "Answer", ""

  manager = WorkerManager(
    settings=settings, store=store, custom_runner=runner,
    on_job_event=lambda *_: finished.set(),
  )
  job = manager.submit_job(task_name="Question", prompt="Explain this", answer_only=True)
  assert finished.wait(3)
  save_deeper_ai_config(store, model_id="codex:gpt-6-luna:high")
  snapshot = store.get_job(job["job_id"])
  assert captured[0]["backend"] == snapshot["backend"] == backend
  assert snapshot["model_id"] == model
  assert snapshot["reasoning_effort"] == effort
  assert get_deeper_ai_config(store, settings)["model_id"] == "codex:gpt-6-luna:high"


def test_legacy_codex_selection_migrates_and_blocked_model_is_rejected(tmp_path):
  settings = Settings(state_dir=tmp_path)
  store = VoiceStateStore(settings.db_path)
  store.set_context("deeper_ai_config", '{"model_id":"gpt-6.1-sol","reasoning_effort":"high"}')
  assert get_deeper_ai_config(store, settings)["model_id"] == "codex:gpt-6.1-sol:high"
  for model in ("qwen", "codex:qwen:high", "codex:gpt-6.1-sol:--bad"):
    with pytest.raises(ValueError):
      parse_model_selection(model)


def test_unconfigured_deeper_ai_uses_env_settings(tmp_path):
  settings = Settings(
    state_dir=tmp_path,
    default_codex_model="gpt-6-luna",
    codex_reasoning_effort="xhigh",
  )
  store = VoiceStateStore(settings.db_path)
  cfg = get_deeper_ai_config(store, settings)
  assert cfg == {
    "model_id": "codex:gpt-6-luna:xhigh",
    "backend": "codex",
    "model": "gpt-6-luna",
    "reasoning_effort": "xhigh",
  }

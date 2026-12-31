"""Persist and expose the model choices used by AGY mobile's model picker."""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import threading
import time
from pathlib import Path
from typing import Any

from .config import Settings
from .state import VoiceStateStore

CONTEXT_KEY = "deeper_ai_config"
DEFAULT_MODEL_ID = "codex:gpt-6.1-sol:high"
CODEX_EFFORTS = ("medium", "high", "xhigh")
ALLOWED_EFFORTS = ("low", "medium", "high", "xhigh", "max", "ultra", "persistent")
MODEL_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,79}$")
MODEL_CACHE_TTL_SEC = 120.0
EFFORT_RE = re.compile(r"^[a-z][a-z0-9_-]{0,20}$")

FALLBACK_AGY_MODELS: list[dict[str, str]] = [
  {"id": "gemini-4-neon-high", "backend": "agy", "model": "gemini-4-neon-high", "effort": "", "label": "Gemini Neon (High)"},
  {"id": "gemini-4-neon-xhigh", "backend": "agy", "model": "gemini-4-neon-xhigh", "effort": "", "label": "Gemini Neon (XHigh)"},
  {"id": "gemini-helium-high", "backend": "agy", "model": "gemini-helium-high", "effort": "", "label": "Gemini Helium (High)"},
  {"id": "gemini-pro-orchestrator-neon", "backend": "agy", "model": "gemini-pro-orchestrator-neon", "effort": "", "label": "Orchestrator (Neon)"},
  {"id": "claude-opus-5-5-high", "backend": "agy", "model": "claude-opus-5-5-high", "effort": "", "label": "Claude Opus 5.5 (High)"},
  {"id": "claude-sonnet-5-5-high", "backend": "agy", "model": "claude-sonnet-5-5-high", "effort": "", "label": "Claude Sonnet 5.5 (High)"},
]


def _agy_binary() -> str:
  override = os.environ.get("VOICE_AGY_BIN", "").strip()
  if override:
    return override
  found = shutil.which("agy")
  if found:
    return found
  fallback = Path.home() / "bin" / "agy"
  return str(fallback) if fallback.is_file() else ""


def _codex_binary() -> str:
  for env_name in ("VOICE_CODEX_BIN", "EIEL_CODEX_REAL_BIN"):
    override = os.environ.get(env_name, "").strip()
    if override and Path(override).expanduser().is_file():
      return str(Path(override).expanduser())
  found = shutil.which("codex")
  if found:
    return found
  for candidate in (Path("/usr/local/bin/codex"), Path.home() / ".local" / "bin" / "codex"):
    if candidate.is_file():
      return str(candidate)
  return ""


class DeeperAiModelCatalog:
  """Live AGY and Codex choices, matching the AGY mobile combo picker."""

  def __init__(self) -> None:
    self._lock = threading.Lock()
    self._cached_at = 0.0
    self._cached: list[dict[str, str]] | None = None

  def list_models(self, *, force_refresh: bool = False) -> list[dict[str, str]]:
    with self._lock:
      if (
        not force_refresh
        and self._cached is not None
        and time.monotonic() - self._cached_at < MODEL_CACHE_TTL_SEC
      ):
        return [dict(row) for row in self._cached]

    models = self._fetch_agy_models() + self._fetch_codex_models()
    with self._lock:
      self._cached = models
      self._cached_at = time.monotonic()
    return [dict(row) for row in models]

  def _fetch_agy_models(self) -> list[dict[str, str]]:
    binary = _agy_binary()
    if not binary:
      return []
    try:
      result = subprocess.run(
        [binary, "models"],
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        timeout=12,
        check=False,
      )
      if result.returncode == 0:
        parsed: list[dict[str, str]] = []
        seen: set[str] = set()
        for raw_line in result.stdout.splitlines():
          line = raw_line.strip()
          if not line or "\t" not in line:
            continue
          model_id, label = (part.strip() for part in line.split("\t", 1))
          if not model_id or not label or "qwen" in f"{model_id} {label}".lower() or model_id in seen:
            continue
          seen.add(model_id)
          parsed.append({"id": model_id, "backend": "agy", "model": model_id, "effort": "", "label": label})
        if parsed:
          return parsed
    except (OSError, subprocess.SubprocessError):
      pass
    return [dict(row) for row in FALLBACK_AGY_MODELS]

  def _fetch_codex_models(self) -> list[dict[str, str]]:
    binary = _codex_binary()
    if not binary:
      return []
    try:
      result = subprocess.run(
        [binary, "debug", "models"],
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        timeout=12,
        check=False,
      )
      if result.returncode != 0:
        return []
      data = json.loads(result.stdout)
    except (OSError, ValueError, subprocess.SubprocessError):
      return []
    rows = data.get("models") if isinstance(data, dict) else []
    if not isinstance(rows, list):
      return []

    out: list[dict[str, str]] = []
    seen: set[str] = set()
    effort_labels = {"medium": "Med", "high": "High", "xhigh": "XHigh"}
    for row in rows:
      if not isinstance(row, dict):
        continue
      slug = str(row.get("slug") or "").strip()
      if (
        not slug
        or "qwen" in f"{slug} {row.get('display_name') or ''}".lower()
        or str(row.get("visibility") or "list").lower() != "list"
      ):
        continue
      display = str(row.get("display_name") or slug).strip()
      levels = row.get("supported_reasoning_levels")
      available = {
        str(level.get("effort") or "").strip().lower()
        for level in levels if isinstance(level, dict)
      } if isinstance(levels, list) else set()
      efforts = [effort for effort in CODEX_EFFORTS if effort in available]
      if not efforts:
        default = str(row.get("default_reasoning_level") or "medium").strip().lower()
        efforts = [default if MODEL_ID_RE.fullmatch(default) else "medium"]
      for effort in efforts:
        option_id = f"codex:{slug}:{effort}"
        if option_id in seen:
          continue
        seen.add(option_id)
        out.append({
          "id": option_id,
          "backend": "codex",
          "model": slug,
          "effort": effort,
          "label": f"Codex · {display} ({effort_labels.get(effort, effort.title())})",
        })
    return out


_catalog = DeeperAiModelCatalog()


def parse_model_selection(model_id: str, reasoning_effort: str = "") -> dict[str, str]:
  """Resolve an AGY picker ID or an older direct Codex model/effort pair."""
  raw = str(model_id or "").strip()
  effort_hint = str(reasoning_effort or "").strip().lower()
  if raw.startswith("codex:"):
    parts = raw.split(":", 2)
    if (
      len(parts) != 3
      or not MODEL_ID_RE.fullmatch(parts[1])
      or "qwen" in parts[1].lower()
      or not EFFORT_RE.fullmatch(parts[2])
    ):
      raise ValueError("Choose a valid Codex model configuration")
    return {"model_id": raw, "backend": "codex", "model": parts[1], "reasoning_effort": parts[2]}

  if not MODEL_ID_RE.fullmatch(raw) or "qwen" in raw.lower():
    raise ValueError("Choose a valid model ID")
  if raw.startswith("gpt-"):
    effort = effort_hint if effort_hint in ALLOWED_EFFORTS else "high"
    return {
      "model_id": f"codex:{raw}:{effort}",
      "backend": "codex",
      "model": raw,
      "reasoning_effort": effort,
    }
  return {"model_id": raw, "backend": "agy", "model": raw, "reasoning_effort": ""}


def get_deeper_ai_config(store: VoiceStateStore, settings: Settings) -> dict[str, str]:
  raw = store.get_context(CONTEXT_KEY)
  try:
    stored = json.loads(raw) if raw else {}
  except (TypeError, ValueError):
    stored = {}
  if not isinstance(stored, dict):
    stored = {}
  saved_model_id = str(stored.get("model_id") or "").strip()
  saved_effort = str(stored.get("reasoning_effort") or "").strip().lower()
  if saved_model_id:
    try:
      return parse_model_selection(saved_model_id, saved_effort or settings.codex_reasoning_effort)
    except ValueError:
      pass
  env_model = str(settings.default_codex_model or "").strip()
  env_effort = str(settings.codex_reasoning_effort or "").strip().lower()
  if env_model:
    try:
      return parse_model_selection(env_model, env_effort)
    except ValueError:
      pass
  return parse_model_selection(DEFAULT_MODEL_ID)


def save_deeper_ai_config(
  store: VoiceStateStore,
  *,
  model_id: str,
  reasoning_effort: str = "",
) -> dict[str, str]:
  selected = parse_model_selection(model_id, reasoning_effort)
  store.set_context(
    CONTEXT_KEY,
    json.dumps(
      {"model_id": selected["model_id"], "reasoning_effort": selected["reasoning_effort"]},
      separators=(",", ":"),
    ),
  )
  return selected


def deeper_ai_config_response(
  config: dict[str, str],
  *,
  force_refresh: bool = False,
) -> dict[str, Any]:
  options = _catalog.list_models(force_refresh=force_refresh)
  if not options:
    options = [{
      "id": DEFAULT_MODEL_ID,
      "backend": "codex",
      "model": "gpt-6.1-sol",
      "effort": "high",
      "label": "Codex · GPT-6.1 Sol (High)",
    }]
  if all(option["id"] != config["model_id"] for option in options):
    options.append({
      "id": config["model_id"],
      "backend": config["backend"],
      "model": config["model"],
      "effort": config["reasoning_effort"],
      "label": f"Saved · {config['model_id']}",
    })
  return {
    **config,
    "model_options": options,
    "reasoning_efforts": list(ALLOWED_EFFORTS),
  }

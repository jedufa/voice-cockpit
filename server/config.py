"""Configuration for the voice-cockpit server."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]


@dataclass(frozen=True)
class Settings:
  host: str = "127.0.0.1"
  port: int = 8820
  state_dir: Path = field(
    default_factory=lambda: Path.home() / ".local" / "state" / "voice-cockpit"
  )
  models_dir: Path = field(default_factory=lambda: REPO_ROOT / "runtime" / "models")
  artifacts_dir: Path = field(default_factory=lambda: REPO_ROOT / "runtime" / "artifacts")
  scan_root: Path = field(default_factory=Path.home)

  # Front-Desk router config.
  router_provider: str = "codex"  # codex | agy_helium | api | heuristic
  router_model: str = "gpt-6-luna"
  router_api_url: str = ""
  router_api_key: str = ""
  router_timeout_s: float = 60.0
  router_max_turns_before_recycle: int = 40

  # STT / TTS settings
  stt_model_name: str = "sherpa-onnx-streaming-zipformer-en-2023-06-26"
  stt_second_pass_model_name: str = "sherpa-onnx-nemo-parakeet-tdt-0.6b-v2-int8"
  stt_num_threads: int = 4
  tts_voice_name: str = "en_US-lessac-medium"

  # Worker / watchdog settings
  worker_stall_sec: float = 180.0
  worker_timeout_sec: float = 3600.0
  watchdog_interval_sec: float = 2.0
  flight_recorder_retention_sec: float = 24 * 3600.0
  default_worker_backend: str = "codex"
  default_worker_model: str = "gemini-4-neon-high"
  default_codex_model: str = "gpt-6.1-sol"
  answer_fallback_models: str = "claude-sonnet-5-5-high,gemini-4-neon-high"
  codex_reasoning_effort: str = "high"
  codex_sandbox: str = ""
  codex_worker_wrapper: str = ""

  @property
  def db_path(self) -> Path:
    return self.state_dir / "voice_cockpit.sqlite3"

  @property
  def audio_cache_dir(self) -> Path:
    return self.state_dir / "audio_cache"

  @property
  def clip_cache_dir(self) -> Path:
    return self.state_dir / "clip_cache"

  @property
  def vocab_path(self) -> Path:
    return self.state_dir / "vocab.txt"

  @property
  def rules_path(self) -> Path:
    return self.state_dir / "rules.md"

  @property
  def corrections_history_path(self) -> Path:
    return self.state_dir / "corrections_history.jsonl"

  @property
  def apk_path(self) -> Path:
    return self.artifacts_dir / "voice-cockpit-release.apk"

  @property
  def apk_build_id_path(self) -> Path:
    return self.artifacts_dir / "voice-cockpit-build-id.txt"

  @property
  def stt_model_dir(self) -> Path:
    return self.models_dir / "stt" / self.stt_model_name

  @property
  def stt_second_pass_dir(self) -> Path:
    return self.models_dir / "stt" / self.stt_second_pass_model_name

  @property
  def tts_onnx_path(self) -> Path:
    return self.models_dir / "tts" / f"{self.tts_voice_name}.onnx"

  @property
  def tts_config_path(self) -> Path:
    return self.models_dir / "tts" / f"{self.tts_voice_name}.onnx.json"

  def ensure_dirs(self) -> None:
    self.state_dir.mkdir(parents=True, exist_ok=True)
    self.audio_cache_dir.mkdir(parents=True, exist_ok=True)
    self.clip_cache_dir.mkdir(parents=True, exist_ok=True)
    self.models_dir.mkdir(parents=True, exist_ok=True)
    self.artifacts_dir.mkdir(parents=True, exist_ok=True)


def load_settings() -> Settings:
  state_dir = Path(
    os.environ.get("VOICE_COCKPIT_STATE_DIR", "").strip()
    or (Path.home() / ".local" / "state" / "voice-cockpit")
  ).expanduser().resolve()
  models_dir = Path(
    os.environ.get("VOICE_COCKPIT_MODELS_DIR", "").strip()
    or (REPO_ROOT / "runtime" / "models")
  ).expanduser().resolve()
  artifacts_dir = Path(
    os.environ.get("VOICE_COCKPIT_ARTIFACTS_DIR", "").strip()
    or (REPO_ROOT / "runtime" / "artifacts")
  ).expanduser().resolve()
  scan_root = Path(
    os.environ.get("VOICE_COCKPIT_SCAN_ROOT", "").strip() or Path.home()
  ).expanduser().resolve()

  provider = os.environ.get("VOICE_ROUTER_PROVIDER", "codex").strip().lower()
  if provider not in {"codex", "agy_helium", "api", "heuristic"}:
    provider = "codex"

  return Settings(
    host=os.environ.get("VOICE_COCKPIT_HOST", "127.0.0.1").strip() or "127.0.0.1",
    port=int(os.environ.get("VOICE_COCKPIT_PORT", "8820") or "8820"),
    state_dir=state_dir,
    models_dir=models_dir,
    artifacts_dir=artifacts_dir,
    scan_root=scan_root,
    router_provider=provider,
    router_model=os.environ.get("VOICE_ROUTER_MODEL", "gpt-6-luna").strip() or "gpt-6-luna",
    router_api_url=os.environ.get("VOICE_ROUTER_API_URL", "").strip(),
    router_api_key=os.environ.get("VOICE_ROUTER_API_KEY", "").strip(),
    router_timeout_s=float(os.environ.get("VOICE_ROUTER_TIMEOUT_S", "60.0") or "60.0"),
    router_max_turns_before_recycle=max(
      1, int(os.environ.get("VOICE_ROUTER_MAX_TURNS", "40") or "40")
    ),
    stt_model_name=os.environ.get(
      "VOICE_STT_MODEL_NAME", "sherpa-onnx-streaming-zipformer-en-2023-06-26"
    ).strip(),
    stt_second_pass_model_name=os.environ.get(
      "VOICE_STT_SECOND_PASS_MODEL_NAME", "sherpa-onnx-nemo-parakeet-tdt-0.6b-v2-int8"
    ).strip(),
    stt_num_threads=max(1, int(os.environ.get("VOICE_STT_NUM_THREADS", "4") or "4")),
    tts_voice_name=os.environ.get("VOICE_TTS_VOICE_NAME", "en_US-lessac-medium").strip(),
    worker_stall_sec=float(os.environ.get("VOICE_WORKER_STALL_SEC", "180") or "180"),
    worker_timeout_sec=float(os.environ.get("VOICE_WORKER_TIMEOUT_SEC", "3600") or "3600"),
    watchdog_interval_sec=float(os.environ.get("VOICE_WATCHDOG_INTERVAL_SEC", "2.0") or "2.0"),
    default_worker_backend=os.environ.get("VOICE_DEFAULT_BACKEND", "codex").strip().lower() or "codex",
    default_worker_model=os.environ.get("VOICE_DEFAULT_MODEL", "gemini-4-neon-high").strip() or "gemini-4-neon-high",
    default_codex_model=os.environ.get("VOICE_CODEX_MODEL", "gpt-6.1-sol").strip() or "gpt-6.1-sol",
    answer_fallback_models=os.environ.get(
      "VOICE_ANSWER_FALLBACK_MODELS", "claude-sonnet-5-5-high,gemini-4-neon-high"
    ).strip(),
    codex_reasoning_effort=os.environ.get("VOICE_CODEX_REASONING_EFFORT", "high").strip() or "high",
    codex_sandbox=os.environ.get("VOICE_CODEX_SANDBOX", "").strip(),
    codex_worker_wrapper=os.environ.get("VOICE_CODEX_WRAPPER", "").strip(),
  )

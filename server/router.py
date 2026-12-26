"""Front-Desk Router: Lane 0 deterministic fast-path + persistent warm agy Helium instant router."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import signal
import subprocess
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import httpx

from .config import Settings
from .correction_log import CorrectionLog, extract_rule_from_utterance
from .scripts_lane import OWNER_DEFAULT_EMAIL, ScriptRegistry, discover_active_repo_names
from .state import VoiceStateStore
from .workers import find_agy_binary, terminate_process_group

log = logging.getLogger(__name__)


@dataclass
class RouterDecision:
  lane: str  # lane0 | direct | laneA | laneB | laneC | correction | confirm
  actions: list[dict[str, Any]] = field(default_factory=list)
  spoken_reply: str = ""
  cue: str = ""  # rising_chime | inbox_knock | soft_tick | offline_double_beep | ""
  needs_confirmation: dict[str, Any] | None = None
  router_ms: float = 0.0
  provider: str = "lane0"

  def to_dict(self) -> dict[str, Any]:
    return {
      "lane": self.lane,
      "actions": self.actions,
      "spoken_reply": self.spoken_reply,
      "cue": self.cue,
      "needs_confirmation": self.needs_confirmation,
      "router_ms": round(self.router_ms, 2),
      "provider": self.provider,
    }


def _extract_seconds(text: str, default: int = 30) -> int:
  m = re.search(r"(\d+)\s*(?:s|sec|secs|second|seconds|m|min|mins|minute|minutes)?", text)
  if not m:
    return default
  val = int(m.group(1))
  if any(u in text[m.end() - 1 : m.end() + 5].lower() for u in ("m", "min")):
    return min(300, max(5, val * 60))
  return min(300, max(5, val))


def _derive_task_name(prompt: str) -> str:
  cleaned = re.sub(r"\s+", " ", prompt.strip())
  words = [w for w in re.split(r"[^a-zA-Z0-9-]+", cleaned) if w]
  stop = {"please", "can", "you", "tell", "my", "coding", "agent", "to", "the", "a", "an", "and"}
  picked = [w for w in words if w.lower() not in stop][:4]
  if not picked:
    return "Background task"
  label = " ".join(picked)
  return label[0].upper() + label[1:]


class AgyHeliumRouterClient:
  """Persistent warm agy stream-json process running gemini-helium-low for instant routing."""

  def __init__(
    self,
    *,
    model: str = "gemini-helium-low",
    cwd: Path | None = None,
    max_turns_before_recycle: int = 40,
  ) -> None:
    self.model = model or "gemini-helium-low"
    self.cwd = Path(cwd) if cwd else Path.home()
    self.max_turns_before_recycle = max(1, int(max_turns_before_recycle))
    self._proc: subprocess.Popen[str] | None = None
    self._turns = 0
    self._warm = False
    self._thread_lock = threading.Lock()
    self._async_lock: asyncio.Lock | None = None
    self._async_lock_loop: asyncio.AbstractEventLoop | None = None
    self._closed = False

  @property
  def is_warm(self) -> bool:
    proc = self._proc
    return bool(self._warm and proc is not None and proc.poll() is None)

  def _get_async_lock(self) -> asyncio.Lock:
    loop = asyncio.get_running_loop()
    if self._async_lock is None or self._async_lock_loop is not loop:
      self._async_lock = asyncio.Lock()
      self._async_lock_loop = loop
    return self._async_lock

  def _ensure_started_sync(self, init_timeout_s: float = 8.0) -> bool:
    if self._closed:
      return False
    if self._proc is not None and self._proc.poll() is None and self._turns < self.max_turns_before_recycle:
      return True
    self._stop_proc_sync()
    binary = find_agy_binary()
    if not binary:
      log.warning("agy binary not found; AgyHeliumRouterClient unavailable")
      return False
    self.cwd.mkdir(parents=True, exist_ok=True)
    cmd = [
      binary,
      "--model",
      self.model,
      "--disable-slash-commands",
      "--input-format",
      "stream-json",
      "--output-format",
      "stream-json",
    ]
    try:
      proc = subprocess.Popen(
        cmd,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        text=True,
        cwd=str(self.cwd),
        bufsize=1,
        start_new_session=True,
      )
    except Exception as exc:
      log.warning("Failed to start agy Helium router: %s", exc)
      return False

    self._proc = proc
    self._turns = 0
    self._warm = False

    # Wait for the init event so turn 1 is warm and ready.
    init_ok = self._readline_until_event_sync(proc, target_event="init", timeout_s=init_timeout_s)
    if init_ok is not None:
      self._warm = True
      log.info("Warmed persistent agy Helium router (%s, pid=%d)", self.model, proc.pid)
      return True
    log.warning("agy Helium router failed to emit init within %.1fs; terminating", init_timeout_s)
    self._stop_proc_sync()
    return False

  @staticmethod
  def _readline_until_event_sync(
    proc: subprocess.Popen[str],
    *,
    target_event: str,
    timeout_s: float,
  ) -> dict[str, Any] | None:
    result_box: list[dict[str, Any] | None] = [None]
    done = threading.Event()

    def reader() -> None:
      try:
        assert proc.stdout is not None
        while True:
          line = proc.stdout.readline()
          if not line:
            break
          raw = line.strip()
          if not raw:
            continue
          try:
            evt = json.loads(raw)
          except Exception:
            continue
          if isinstance(evt, dict) and evt.get("event") == target_event:
            result_box[0] = evt
            break
      except Exception:
        pass
      finally:
        done.set()

    t = threading.Thread(target=reader, name="helium-router-read", daemon=True)
    t.start()
    if not done.wait(timeout=max(0.5, timeout_s)):
      return None
    return result_box[0]

  def _route_prompt_sync(self, prompt_text: str, timeout_s: float) -> str | None:
    with self._thread_lock:
      if not self._ensure_started_sync(init_timeout_s=min(8.0, max(3.0, timeout_s))):
        return None
      proc = self._proc
      if proc is None or proc.stdin is None or proc.stdout is None or proc.poll() is not None:
        return None
      payload = json.dumps({"event": "user", "message": {"content": prompt_text}}, ensure_ascii=False)
      try:
        proc.stdin.write(payload + "\n")
        proc.stdin.flush()
      except Exception as exc:
        log.warning("Failed writing to agy Helium router stdin (%s); recycling", exc)
        self._stop_proc_sync()
        return None

      evt = self._readline_until_event_sync(proc, target_event="result", timeout_s=timeout_s)
      if evt is None:
        log.warning("agy Helium router timed out after %.1fs or exited; recycling", timeout_s)
        self._stop_proc_sync()
        return None

      self._turns += 1
      res = evt.get("result") if isinstance(evt.get("result"), dict) else {}
      status = str(res.get("status") or "").upper()
      if status and status != "SUCCESS":
        log.warning("agy Helium router returned status=%s err=%s", status, res.get("error", ""))
        return None
      response = str(res.get("response") or "").strip()
      if self._turns >= self.max_turns_before_recycle:
        self._stop_proc_sync()
      return response or None

  async def route_prompt(self, prompt_text: str, timeout_s: float) -> str | None:
    async with self._get_async_lock():
      return await asyncio.to_thread(self._route_prompt_sync, prompt_text, timeout_s)

  def warm_start(self) -> None:
    """Start and warm the persistent Helium process on a daemon thread."""
    if self._closed:
      return

    def _warm() -> None:
      with self._thread_lock:
        self._ensure_started_sync(init_timeout_s=10.0)

    threading.Thread(target=_warm, name="helium-router-warm", daemon=True).start()

  def _stop_proc_sync(self) -> None:
    self._warm = False
    proc = self._proc
    self._proc = None
    self._turns = 0
    if proc is None:
      return
    try:
      if proc.stdin:
        proc.stdin.close()
    except Exception:
      pass
    try:
      if proc.poll() is None:
        terminate_process_group(proc, graceful_signal=signal.SIGTERM)
    except Exception:
      pass
    try:
      if proc.stdout:
        proc.stdout.close()
    except Exception:
      pass

  def close(self) -> None:
    self._closed = True
    with self._thread_lock:
      self._stop_proc_sync()


class FrontDeskRouter:
  """Routes voice transcripts across Lane 0, direct replies, A (control), B (scripts), C (workers), and Correction Log."""

  def __init__(
    self,
    *,
    settings: Settings,
    store: VoiceStateStore,
    correction_log: CorrectionLog,
    scripts: ScriptRegistry,
    helium_client: AgyHeliumRouterClient | None = None,
  ) -> None:
    self.settings = settings
    self.store = store
    self.correction_log = correction_log
    self.scripts = scripts
    if helium_client is not None:
      self.helium_client: AgyHeliumRouterClient | None = helium_client
    elif settings.router_provider == "agy_helium":
      self.helium_client = AgyHeliumRouterClient(
        model=settings.router_model,
        cwd=settings.state_dir,
        max_turns_before_recycle=settings.router_max_turns_before_recycle,
      )
    else:
      self.helium_client = None

  @property
  def is_warm(self) -> bool:
    if self.helium_client is not None:
      return self.helium_client.is_warm
    return True

  def warm_start(self) -> None:
    if self.helium_client is not None:
      self.helium_client.warm_start()

  def close(self) -> None:
    if self.helium_client is not None:
      self.helium_client.close()

  async def route(
    self,
    transcript: str,
    phone_state: dict[str, Any] | None = None,
  ) -> RouterDecision:
    t0 = time.monotonic()
    text = " ".join(str(transcript or "").strip().split())
    state = phone_state or {}
    if not text:
      return RouterDecision(
        lane="lane0",
        actions=[],
        spoken_reply="",
        cue="",
        router_ms=(time.monotonic() - t0) * 1000.0,
        provider="lane0",
      )

    # 1. Active confirmation reply check (highest priority).
    pending = self.store.get_latest_pending_confirmation()
    if pending is not None:
      decision = self._check_confirmation_reply(text, pending)
      if decision is not None:
        decision.router_ms = (time.monotonic() - t0) * 1000.0
        return decision

    # 2. Lane 0 deterministic fast-path (<5ms, zero LLM).
    lane0 = self._route_lane0(text, state)
    if lane0 is not None:
      lane0.router_ms = (time.monotonic() - t0) * 1000.0
      return lane0

    # 3. Lane 1: fast Front-Desk AI (persistent warm agy Helium instant by default).
    relevant_rules = self.correction_log.retrieve_relevant_rules(text, state, top_k=8)
    ai_decision: RouterDecision | None = None
    if self.settings.router_provider == "agy_helium" and self.helium_client is not None:
      ai_decision = await self._route_helium(text, state, relevant_rules)
    elif self.settings.router_provider == "api" and self.settings.router_api_url:
      ai_decision = await self._route_openai_compat_api(text, state, relevant_rules)
    elif self.settings.router_provider == "ollama":
      ai_decision = await self._route_ollama(text, state, relevant_rules)

    if ai_decision is None:
      ai_decision = self._route_heuristic(text, state)

    ai_decision.router_ms = (time.monotonic() - t0) * 1000.0
    return ai_decision

  def _check_confirmation_reply(self, text: str, pending: dict[str, Any]) -> RouterDecision | None:
    low = text.lower().strip(".,!? ")
    if re.search(r"\b(yes|yeah|yep|confirm|go ahead|do it|proceed|okay|ok)\b", low):
      return RouterDecision(
        lane="confirm",
        actions=[{"type": "confirm_action", "action_id": pending["action_id"], "decision": "confirm"}],
        spoken_reply="Confirmed.",
        cue="rising_chime",
        provider="lane0",
      )
    if re.search(r"\b(no|nope|cancel|stop|abort|don't|dont|never mind)\b", low):
      return RouterDecision(
        lane="confirm",
        actions=[{"type": "confirm_action", "action_id": pending["action_id"], "decision": "cancel"}],
        spoken_reply="Cancelled.",
        cue="soft_tick",
        provider="lane0",
      )
    return None

  def _route_lane0(self, text: str, state: dict[str, Any]) -> RouterDecision | None:
    low = text.lower().strip(".,!? ")
    mode = str(state.get("mode") or "idle").lower()

    # Explicit spoken correction / learning loop.
    if re.match(
      r"^(?:no,?\s*)?(?:you got that wrong|that's wrong|next time\b|remember that\b|from now on\b)",
      low,
    ):
      rule = extract_rule_from_utterance(text)
      return RouterDecision(
        lane="correction",
        actions=[{"type": "record_correction", "utterance": text, "rule": rule}],
        spoken_reply="Got it. Saved that rule for next time.",
        cue="rising_chime",
        provider="lane0",
      )

    # Explicit vocab hotword addition: "add word Kubernetes"
    m_vocab = re.match(r"^add (?:word|term|vocab(?:ulary)?) (.+)$", low)
    if m_vocab:
      term = m_vocab.group(1).strip(" .,")
      return RouterDecision(
        lane="correction",
        actions=[{"type": "add_vocab", "terms": [term]}],
        spoken_reply=f"Added {term} to speech vocabulary.",
        cue="rising_chime",
        provider="lane0",
      )

    # Shutdown prompt extension.
    if mode == "shutdown_prompt":
      if low in {"no", "keep listening", "stay on", "stay awake", "don't shut down", "wait"}:
        return RouterDecision(
          lane="laneA",
          actions=[{"type": "client_cmd", "cmd": "extend_session"}],
          spoken_reply="Timer doubled. Still listening.",
          cue="rising_chime",
          provider="lane0",
        )

    # Compound utterance guard: don't intercept "archive this and tell my coding agent..." in Lane 0 single-cmd table.
    if " and " in low:
      return None

    # Reply window / inbox announcement shortcuts.
    if mode == "reply_window":
      if low in {"yes", "yeah", "yep", "read it", "play it", "go ahead", "sure"}:
        item_id = state.get("announced_item_id") or self.store.get_context("last_announced_item_id")
        return RouterDecision(
          lane="laneA",
          actions=[{"type": "client_cmd", "cmd": "play_item", "item_id": item_id}],
          spoken_reply="",
          cue="",
          provider="lane0",
        )
      if low in {"not now", "later", "no", "nope", "defer"}:
        return RouterDecision(
          lane="laneA",
          actions=[{"type": "client_cmd", "cmd": "defer_item"}],
          spoken_reply="",
          cue="soft_tick",
          provider="lane0",
        )

    # Universal playback/inbox control phrases.
    if low in {"stop", "pause", "quiet", "shut up", "be quiet"}:
      return RouterDecision(
        lane="laneA",
        actions=[{"type": "client_cmd", "cmd": "stop"}],
        spoken_reply="",
        cue="",
        provider="lane0",
      )
    if low in {"resume", "continue", "keep reading"}:
      return RouterDecision(
        lane="laneA",
        actions=[{"type": "client_cmd", "cmd": "resume"}],
        spoken_reply="",
        cue="",
        provider="lane0",
      )
    if low in {"next", "skip", "skip it", "next item", "next one"}:
      return RouterDecision(
        lane="laneA",
        actions=[{"type": "client_cmd", "cmd": "next"}],
        spoken_reply="",
        cue="",
        provider="lane0",
      )
    if low in {"repeat", "say that again", "repeat that"}:
      return RouterDecision(
        lane="laneA",
        actions=[{"type": "client_cmd", "cmd": "repeat"}],
        spoken_reply="",
        cue="",
        provider="lane0",
      )
    if low in {"archive", "archive this", "archive it", "mark done", "dismiss"}:
      item_id = state.get("current_item_id") or state.get("announced_item_id") or self.store.get_context("last_announced_item_id")
      return RouterDecision(
        lane="laneA",
        actions=[{"type": "client_cmd", "cmd": "archive", "item_id": item_id}],
        spoken_reply="Archived.",
        cue="rising_chime",
        provider="lane0",
      )
    if low in {"what's waiting", "whats waiting", "check inbox", "inbox", "any updates", "backlog"}:
      return RouterDecision(
        lane="laneB",
        actions=[{"type": "script", "name": "inbox_summary", "args": {}}],
        spoken_reply="",
        cue="",
        provider="lane0",
      )
    if low in {"read the full version", "read full version", "full version", "full text", "read the full text"}:
      item_id = state.get("current_item_id") or state.get("announced_item_id") or self.store.get_context("last_announced_item_id")
      return RouterDecision(
        lane="laneA",
        actions=[{"type": "client_cmd", "cmd": "read_full", "item_id": item_id}],
        spoken_reply="",
        cue="",
        provider="lane0",
      )
    if low.startswith(("rewind", "go back", "back ")):
      sec = _extract_seconds(low, default=30)
      return RouterDecision(
        lane="laneA",
        actions=[{"type": "client_cmd", "cmd": "seek", "delta_sec": -sec}],
        spoken_reply="",
        cue="",
        provider="lane0",
      )
    if low.startswith(("forward", "fast forward", "skip ahead")):
      sec = _extract_seconds(low, default=30)
      return RouterDecision(
        lane="laneA",
        actions=[{"type": "client_cmd", "cmd": "seek", "delta_sec": sec}],
        spoken_reply="",
        cue="",
        provider="lane0",
      )
    if low in {"keep listening", "extend timer", "stay listening"}:
      return RouterDecision(
        lane="laneA",
        actions=[{"type": "client_cmd", "cmd": "extend_session"}],
        spoken_reply="Timer doubled.",
        cue="rising_chime",
        provider="lane0",
      )
    if low in {
      "server status",
      "what is the server status",
      "what's the server status",
      "whats the server status",
      "how is the server",
      "how's the server",
      "check server",
      "check server status",
    }:
      return RouterDecision(
        lane="laneB",
        actions=[{"type": "script", "name": "server_status", "args": {}}],
        spoken_reply="",
        cue="",
        provider="lane0",
      )
    if low in {
      "active repos",
      "my active repos",
      "useful repos",
      "what repos am i working on",
      "what are my active repos",
      "what repos are active",
      "which repos am i working on",
    }:
      return RouterDecision(
        lane="laneB",
        actions=[{"type": "script", "name": "active_repos", "args": {}}],
        spoken_reply="",
        cue="",
        provider="lane0",
      )
    if low in {"mail status", "check mail status", "is email working", "email status"}:
      return RouterDecision(
        lane="laneB",
        actions=[{"type": "script", "name": "mail_status", "args": {}}],
        spoken_reply="",
        cue="",
        provider="lane0",
      )
    if low in {"disk and gpu", "gpu status", "disk space", "check gpu", "check disk"}:
      return RouterDecision(
        lane="laneB",
        actions=[{"type": "script", "name": "disk_and_gpu", "args": {}}],
        spoken_reply="",
        cue="",
        provider="lane0",
      )
    if low in {"running services", "check services", "services status", "service status"}:
      return RouterDecision(
        lane="laneB",
        actions=[{"type": "script", "name": "running_services", "args": {}}],
        spoken_reply="",
        cue="",
        provider="lane0",
      )
    if low in {"agy quota", "check quota", "usage quota", "my quota"}:
      return RouterDecision(
        lane="laneB",
        actions=[{"type": "script", "name": "agy_quota", "args": {}}],
        spoken_reply="",
        cue="",
        provider="lane0",
      )
    if low in {"worker status", "running workers", "any workers running", "check workers"}:
      return RouterDecision(
        lane="laneB",
        actions=[{"type": "script", "name": "worker_status", "args": {}}],
        spoken_reply="",
        cue="",
        provider="lane0",
      )
    if low in {"what time is it", "current time", "what's the time"}:
      return RouterDecision(
        lane="laneB",
        actions=[{"type": "script", "name": "time_check", "args": {}}],
        spoken_reply="",
        cue="",
        provider="lane0",
      )
    return None

  def _build_router_prompt(
    self,
    transcript: str,
    state: dict[str, Any],
    relevant_rules: list[str],
  ) -> list[dict[str, str]]:
    ctx = self.store.get_active_context()
    inbox_items = self.store.list_inbox_items(include_archived=False, limit=5)
    inbox_brief = [{"id": i["id"], "task": i["task_name"], "headline": i["headline"]} for i in inbox_items]
    active_repo_names = discover_active_repo_names(self.settings.scan_root, limit=12)
    system = (
      "You are the ultra-fast Front-Desk Router for an eyes-free voice terminal. "
      "CRITICAL: Do NOT call any tools, do NOT inspect files, and do NOT write code. "
      "Respond immediately in 1 turn with ONLY valid JSON matching:\n"
      '{"lane":"direct|laneA|laneB|laneC|correction","actions":[...],"spoken_reply":"short <=25 words","cue":"rising_chime|"}\n'
      "Rules:\n"
      '- Use "lane":"direct" with "actions":[] and a concise natural "spoken_reply" for greetings ("is anyone there?"), quick questions, or clarifications — NEVER spawn a heavy Lane C worker for a greeting or simple chat.\n'
      '- Lane A phone control: {"type":"client_cmd","cmd":"stop|resume|next|repeat|seek|archive|play_item|defer_item|read_full|extend_session","delta_sec":-30,"item_id":null}\n'
      '- Lane B deterministic script: {"type":"script","name":"<script_name>","args":{}}\n'
      f'- For send_email use args {{"to":"{OWNER_DEFAULT_EMAIL}","subject":"...","text":"...","use_last_inbox":false}}. Default owner email for "email myself" / "my mail" is {OWNER_DEFAULT_EMAIL}. Set use_last_inbox=true if user says "send me that / the last report".\n'
      '- For recent_commits use args {"repo":"<name>","limit":5}.\n'
      '- Lane C heavy terminal worker (ONLY for genuine multi-step coding, file editing, builds, or repo tasks): {"type":"spawn_worker","task_name":"short name","prompt":"clear structured task","repo":"","resume_last":false}\n'
      '- Correction: {"type":"record_correction","rule":"concise rule"}\n'
      "You may emit multiple actions for compound commands (e.g. archive + spawn_worker).\n"
      f"Active repos: {json.dumps(active_repo_names)}\n"
      f"Available scripts: {json.dumps(self.scripts.catalog())}\n"
      f"Correction rules: {json.dumps(relevant_rules)}"
    )
    user = json.dumps(
      {
        "transcript": transcript,
        "phone_state": state,
        "inbox": inbox_brief,
        "last_context": ctx,
      },
      ensure_ascii=False,
    )
    return [{"role": "system", "content": system}, {"role": "user", "content": user}]

  async def _route_helium(
    self,
    transcript: str,
    state: dict[str, Any],
    relevant_rules: list[str],
  ) -> RouterDecision | None:
    assert self.helium_client is not None
    msgs = self._build_router_prompt(transcript, state, relevant_rules)
    prompt = f"{msgs[0]['content']}\n\nInput JSON:\n{msgs[1]['content']}\n\nReturn ONLY raw JSON (no markdown fences)."
    raw = await self.helium_client.route_prompt(prompt, timeout_s=self.settings.router_timeout_s)
    if not raw:
      return None
    return self._parse_ai_json(raw, provider=f"agy_helium:{self.settings.router_model}")

  async def _route_ollama(
    self,
    transcript: str,
    state: dict[str, Any],
    relevant_rules: list[str],
  ) -> RouterDecision | None:
    payload = {
      "model": self.settings.router_model,
      "stream": False,
      "think": False,
      "format": "json",
      "messages": self._build_router_prompt(transcript, state, relevant_rules),
      # CRITICAL: force CPU-only (num_gpu=0) so we never evict other local models from GPU VRAM.
      "options": {
        "num_gpu": 0,
        "num_ctx": 2048,
        "num_predict": 220,
        "temperature": 0.1,
      },
    }
    url = f"{self.settings.router_ollama_url}/api/chat"
    try:
      async with httpx.AsyncClient(timeout=self.settings.router_timeout_s) as client:
        resp = await client.post(url, json=payload)
      if resp.status_code != 200:
        log.warning("Ollama router HTTP %d; falling back to heuristic", resp.status_code)
        return None
      data = resp.json()
      content = str((data.get("message") or {}).get("content") or "").strip()
      return self._parse_ai_json(content, provider=f"ollama:{self.settings.router_model}")
    except Exception as exc:
      log.debug("Ollama router unavailable/timed out (%s); falling back to heuristic", exc)
      return None

  async def _route_openai_compat_api(
    self,
    transcript: str,
    state: dict[str, Any],
    relevant_rules: list[str],
  ) -> RouterDecision | None:
    headers = {"Content-Type": "application/json"}
    if self.settings.router_api_key:
      headers["Authorization"] = f"Bearer {self.settings.router_api_key}"
    payload = {
      "model": self.settings.router_model,
      "messages": self._build_router_prompt(transcript, state, relevant_rules),
      "response_format": {"type": "json_object"},
      "temperature": 0.1,
      "max_tokens": 220,
    }
    try:
      async with httpx.AsyncClient(timeout=self.settings.router_timeout_s) as client:
        resp = await client.post(self.settings.router_api_url, headers=headers, json=payload)
      if resp.status_code != 200:
        return None
      data = resp.json()
      content = str(data["choices"][0]["message"]["content"]).strip()
      return self._parse_ai_json(content, provider=f"api:{self.settings.router_model}")
    except Exception as exc:
      log.debug("API router failed (%s); falling back to heuristic", exc)
      return None

  def _parse_ai_json(self, raw: str, *, provider: str) -> RouterDecision | None:
    try:
      obj = json.loads(raw)
    except Exception:
      start = raw.find("{")
      end = raw.rfind("}")
      if start < 0 or end <= start:
        return None
      try:
        obj = json.loads(raw[start : end + 1])
      except Exception:
        return None
    if not isinstance(obj, dict):
      return None
    lane = str(obj.get("lane") or "").strip()
    spoken_reply = str(obj.get("spoken_reply") or "").strip()
    raw_actions = obj.get("actions")
    clean_actions = (
      [a for a in raw_actions if isinstance(a, dict) and a.get("type")]
      if isinstance(raw_actions, list)
      else []
    )
    if lane == "direct" and spoken_reply:
      return RouterDecision(
        lane="direct",
        actions=[],
        spoken_reply=spoken_reply,
        cue=str(obj.get("cue") or "").strip(),
        provider=provider,
      )
    if not clean_actions:
      if spoken_reply:
        return RouterDecision(
          lane="direct",
          actions=[],
          spoken_reply=spoken_reply,
          cue=str(obj.get("cue") or "").strip(),
          provider=provider,
        )
      return None
    if lane not in {"lane0", "direct", "laneA", "laneB", "laneC", "correction", "confirm"}:
      lane = "laneB"
    return RouterDecision(
      lane=lane,
      actions=clean_actions,
      spoken_reply=spoken_reply,
      cue=str(obj.get("cue") or "").strip(),
      provider=provider,
    )

  def _route_heuristic(self, text: str, state: dict[str, Any]) -> RouterDecision:
    """Deterministic fallback router supporting compound commands & Safety Gate demos."""
    low = text.lower()
    actions: list[dict[str, Any]] = []
    spoken_reply = ""
    cue = ""
    lane = "laneB"

    # Support compound commands like "Archive this and tell my coding agent to fix login bug"
    parts = [p.strip() for p in re.split(r"\s+and\s+(?:then\s+)?", text, maxsplit=1, flags=re.IGNORECASE) if p.strip()]
    if len(parts) == 2:
      p0_low = parts[0].lower()
      p1_low = parts[1].lower()
      if any(w in p0_low for w in ("archive", "skip", "dismiss")):
        item_id = state.get("current_item_id") or state.get("announced_item_id") or self.store.get_context("last_announced_item_id")
        cmd = "archive" if "archive" in p0_low else "next"
        actions.append({"type": "client_cmd", "cmd": cmd, "item_id": item_id})
      if any(w in p1_low for w in ("check my logs", "server status", "status")):
        actions.append({"type": "script", "name": "server_status", "args": {}})
      elif any(w in p1_low for w in ("agent", "coding", "fix", "build", "implement", "refactor", "write")):
        actions.append(
          {
            "type": "spawn_worker",
            "task_name": _derive_task_name(parts[1]),
            "prompt": parts[1],
            "repo": "",
            "resume_last": "also" in p1_low,
          }
        )
        cue = "rising_chime"
        lane = "laneC"
      if actions:
        return RouterDecision(
          lane=lane,
          actions=actions,
          spoken_reply=spoken_reply,
          cue=cue or "rising_chime",
          provider="heuristic",
        )

    # Safety Gate demos & real project-manager email script.
    if "deploy" in low and "staging" in low:
      return RouterDecision(
        lane="laneB",
        actions=[{"type": "script", "name": "deploy_staging", "args": {"target": "staging"}}],
        spoken_reply="",
        cue="",
        provider="heuristic",
      )
    if any(w in low for w in ("send email", "send an email", "email myself", "email me", "send me an email", "mail myself")):
      use_last = any(w in low for w in ("report", "last", "latest", "inbox", "that", "summary"))
      return RouterDecision(
        lane="laneB",
        actions=[
          {
            "type": "script",
            "name": "send_email",
            "args": {
              "to": OWNER_DEFAULT_EMAIL,
              "subject": "" if use_last else "Voice Cockpit Update",
              "text": "" if use_last else text,
              "use_last_inbox": use_last,
            },
          }
        ],
        spoken_reply="",
        cue="",
        provider="heuristic",
      )
    if any(w in low for w in ("delete ", "send external", "push to prod")):
      return RouterDecision(
        lane="laneB",
        actions=[{"type": "script", "name": "external_action_demo", "args": {"target": text}}],
        spoken_reply="",
        cue="",
        provider="heuristic",
      )

    # Lane B script matches.
    if any(w in low for w in ("active repo", "working on", "useful repo")):
      return RouterDecision(
        lane="laneB",
        actions=[{"type": "script", "name": "active_repos", "args": {}}],
        provider="heuristic",
      )
    if "recent commit" in low or "latest commit" in low:
      return RouterDecision(
        lane="laneB",
        actions=[{"type": "script", "name": "recent_commits", "args": {}}],
        provider="heuristic",
      )
    if "mail status" in low or "email working" in low:
      return RouterDecision(
        lane="laneB",
        actions=[{"type": "script", "name": "mail_status", "args": {}}],
        provider="heuristic",
      )
    if "gpu" in low or "disk" in low or "vram" in low:
      return RouterDecision(
        lane="laneB",
        actions=[{"type": "script", "name": "disk_and_gpu", "args": {}}],
        provider="heuristic",
      )
    if "service" in low:
      return RouterDecision(
        lane="laneB",
        actions=[{"type": "script", "name": "running_services", "args": {}}],
        provider="heuristic",
      )
    if "quota" in low:
      return RouterDecision(
        lane="laneB",
        actions=[{"type": "script", "name": "agy_quota", "args": {}}],
        provider="heuristic",
      )
    if "worker" in low:
      return RouterDecision(
        lane="laneB",
        actions=[{"type": "script", "name": "worker_status", "args": {}}],
        provider="heuristic",
      )
    if any(w in low for w in ("server status", "uptime", "cpu", "ram", "memory")):
      return RouterDecision(
        lane="laneB",
        actions=[{"type": "script", "name": "server_status", "args": {}}],
        provider="heuristic",
      )
    if any(w in low for w in ("git status", "dirty repo", "changed files")):
      return RouterDecision(
        lane="laneB",
        actions=[{"type": "script", "name": "git_status_all", "args": {}}],
        provider="heuristic",
      )
    if "list repo" in low or "which repo" in low or "my repos" in low:
      return RouterDecision(
        lane="laneB",
        actions=[{"type": "script", "name": "list_repos", "args": {}}],
        provider="heuristic",
      )
    if "waiting" in low or "inbox" in low or "backlog" in low:
      return RouterDecision(
        lane="laneB",
        actions=[{"type": "script", "name": "inbox_summary", "args": {}}],
        provider="heuristic",
      )
    if "time" in low and len(low.split()) <= 6:
      return RouterDecision(
        lane="laneB",
        actions=[{"type": "script", "name": "time_check", "args": {}}],
        provider="heuristic",
      )

    # Implicit follow-up or heavy coding task -> Lane C worker.
    resume_last = any(phrase in low for phrase in ("tell it to", "also add", "follow up", "same task"))
    return RouterDecision(
      lane="laneC",
      actions=[
        {
          "type": "spawn_worker",
          "task_name": _derive_task_name(text),
          "prompt": text,
          "repo": "",
          "resume_last": resume_last,
        }
      ],
      spoken_reply="",
      cue="rising_chime",
      provider="heuristic",
    )

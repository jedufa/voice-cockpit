"""Heavy terminal worker launcher (agy/codex) with isolated process groups and resume support."""

from __future__ import annotations

import json
import logging
import os
import re
import shutil
import signal
import subprocess
import threading
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable

from .config import Settings
from .state import VoiceStateStore

log = logging.getLogger(__name__)

UUID_RE = re.compile(r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$")
RATE_LIMIT_RE = re.compile(r"(rate limit|quota exceeded|too many requests|429|resource exhausted|expired session|login required)", re.IGNORECASE)
NEEDS_INPUT_RE = re.compile(r"(NEEDS_INPUT:|\[y/N\]|\(y/n\)|overwrite .*?\?|confirm before)", re.IGNORECASE)


def find_agy_binary() -> str:
  override = os.environ.get("VOICE_AGY_BIN", "").strip()
  if override:
    return override
  found = shutil.which("agy")
  if found:
    return found
  fallback = Path.home() / "bin" / "agy"
  return str(fallback) if fallback.is_file() else ""


def find_codex_binary() -> str:
  override = os.environ.get("VOICE_CODEX_BIN", "").strip()
  if override:
    return override
  found = shutil.which("codex")
  if found:
    return found
  for candidate in (Path("/usr/local/bin/codex"), Path.home() / ".local" / "bin" / "codex"):
    if candidate.is_file():
      return str(candidate)
  return ""


def _normalize_uuid(raw: Any) -> str:
  val = str(raw or "").strip()
  return val if UUID_RE.match(val) else ""


def terminate_process_group(proc: subprocess.Popen[str], *, graceful_signal: int = signal.SIGINT) -> None:
  if proc.poll() is not None:
    return
  try:
    pgid = os.getpgid(proc.pid)
  except Exception:
    pgid = None
  for sig, wait_sec in ((graceful_signal, 2.0), (signal.SIGTERM, 2.0), (signal.SIGKILL, 0.5)):
    if proc.poll() is not None:
      return
    try:
      if pgid is not None:
        os.killpg(pgid, sig)
      else:
        proc.send_signal(sig)
    except Exception:
      pass
    deadline = time.monotonic() + wait_sec
    while proc.poll() is None and time.monotonic() < deadline:
      time.sleep(0.05)


@dataclass
class RunningWorker:
  job_id: str
  task_name: str
  backend: str
  process: subprocess.Popen[str] | None = None
  cancel_requested: bool = False
  started_at: float = 0.0


class WorkerManager:
  """Spawns and tracks background terminal agents (agy or codex, or injectable runner for tests)."""

  def __init__(
    self,
    *,
    settings: Settings,
    store: VoiceStateStore,
    custom_runner: Callable[[dict[str, Any], Callable[[str], None], Callable[[], bool]], tuple[str, str, str]] | None = None,
    on_job_event: Callable[[dict[str, Any], str], None] | None = None,
  ) -> None:
    self.settings = settings
    self.store = store
    self._custom_runner = custom_runner
    self._on_job_event = on_job_event
    self._lock = threading.Lock()
    self._running: dict[str, RunningWorker] = {}

  def active_count(self) -> int:
    with self._lock:
      return len(self._running)

  def _resolve_repo_root(self, repo_hint: str) -> str:
    raw = str(repo_hint or "").strip()
    if raw:
      cand = Path(raw).expanduser()
      if not cand.is_absolute():
        cand = self.settings.scan_root / raw
      if cand.is_dir():
        return str(cand.resolve())
    last_repo = self.store.get_context("last_repo_root")
    if last_repo and Path(last_repo).is_dir():
      return last_repo
    fallback = self.settings.scan_root / "agy-mobile"
    if fallback.is_dir():
      return str(fallback.resolve())
    return str(self.settings.scan_root.resolve())

  def submit_job(
    self,
    *,
    capture_id: str = "",
    task_name: str,
    prompt: str,
    repo_root: str = "",
    backend: str = "",
    model_id: str = "",
    conversation_id: str = "",
    resume_last: bool = False,
  ) -> dict[str, Any]:
    clean_prompt = str(prompt or "").strip()
    if not clean_prompt:
      raise ValueError("Worker prompt cannot be empty")
    chosen_backend = (backend or self.settings.default_worker_backend or "agy").lower()
    if chosen_backend not in {"agy", "codex"}:
      chosen_backend = "agy"
    chosen_model = model_id or self.settings.default_worker_model
    resolved_repo = self._resolve_repo_root(repo_root)
    cid = _normalize_uuid(conversation_id)
    if not cid and resume_last:
      cid = _normalize_uuid(self.store.get_context("last_conversation_id"))

    job_id = f"job_{uuid.uuid4().hex[:12]}"
    job = self.store.create_job(
      job_id=job_id,
      capture_id=capture_id,
      task_name=task_name.strip() or "Background task",
      prompt=clean_prompt,
      repo_root=resolved_repo,
      backend=chosen_backend,
      model_id=chosen_model,
      conversation_id=cid,
      status="running",
    )

    rw = RunningWorker(
      job_id=job_id,
      task_name=job["task_name"],
      backend=chosen_backend,
      started_at=time.monotonic(),
    )
    with self._lock:
      self._running[job_id] = rw

    thread = threading.Thread(
      target=self._run_worker,
      args=(rw, job),
      name=f"voice-worker-{job_id}",
      daemon=True,
    )
    thread.start()
    return job

  def resume_job(self, job_id: str, follow_up_prompt: str) -> dict[str, Any]:
    existing = self.store.get_job(job_id)
    if existing is None:
      raise ValueError(f"Job not found: {job_id}")
    return self.submit_job(
      task_name=f"{existing['task_name']} (follow-up)",
      prompt=follow_up_prompt,
      repo_root=str(existing.get("repo_root") or ""),
      backend=str(existing.get("backend") or "agy"),
      model_id=str(existing.get("model_id") or ""),
      conversation_id=str(existing.get("conversation_id") or ""),
    )

  def cancel_job(self, job_id: str) -> bool:
    with self._lock:
      rw = self._running.get(job_id)
      if rw is None:
        return False
      rw.cancel_requested = True
      proc = rw.process
      backend = rw.backend
    if proc is not None and proc.poll() is None:
      sig = signal.SIGINT if backend == "agy" else signal.SIGTERM
      threading.Thread(target=terminate_process_group, args=(proc,), kwargs={"graceful_signal": sig}, daemon=True).start()
    return True

  def cancel_all(self) -> None:
    with self._lock:
      ids = list(self._running.keys())
    for jid in ids:
      self.cancel_job(jid)

  def _run_worker(self, rw: RunningWorker, job: dict[str, Any]) -> None:
    jid = rw.job_id
    try:
      if self._custom_runner is not None:
        status, output, conv_id = self._custom_runner(
          job,
          lambda msg: self.store.update_job(jid, progress=msg),
          lambda: rw.cancel_requested,
        )
        final_status = status if status in {"complete", "failed", "cancelled", "needs_input"} else "complete"
        updated = self.store.update_job(
          jid,
          status=final_status,
          progress="Done" if final_status == "complete" else final_status,
          conversation_id=conv_id or None,
          output_text=output,
          error="" if final_status == "complete" else output[:500],
        )
      elif rw.backend == "codex":
        updated = self._run_codex_subprocess(rw, job)
      else:
        updated = self._run_agy_subprocess(rw, job)
    except Exception as exc:
      detail = str(exc).strip() or exc.__class__.__name__
      updated = self.store.update_job(
        jid,
        status="failed",
        progress="Failed",
        error=detail[:500],
        output_text=detail,
      )
    finally:
      with self._lock:
        self._running.pop(jid, None)

    if updated and self._on_job_event is not None:
      try:
        self._on_job_event(updated, str(updated.get("status") or "complete"))
      except Exception:
        log.exception("on_job_event callback failed for %s", jid)

  def _run_agy_subprocess(self, rw: RunningWorker, job: dict[str, Any]) -> dict[str, Any] | None:
    jid = rw.job_id
    binary = find_agy_binary()
    if not binary:
      return self.store.update_job(
        jid,
        status="failed",
        progress="Missing agy binary",
        error="agy binary not found on PATH.",
      )
    cmd = [
      binary,
      "--model",
      str(job.get("model_id") or self.settings.default_worker_model),
      "--dangerously-skip-permissions",
      "--output-format",
      "stream-json",
      "--print-timeout",
      f"{max(30, int(self.settings.worker_timeout_sec))}s",
    ]
    cid = _normalize_uuid(job.get("conversation_id"))
    if cid:
      cmd.extend(["--conversation", cid])
    cmd.append(f"--print={job['prompt']}")

    proc = subprocess.Popen(
      cmd,
      stdin=subprocess.DEVNULL,
      stdout=subprocess.PIPE,
      stderr=subprocess.STDOUT,
      text=True,
      cwd=str(job.get("repo_root") or self.settings.scan_root),
      bufsize=1,
      start_new_session=True,
    )
    with self._lock:
      rw.process = proc
      if rw.cancel_requested:
        terminate_process_group(proc, graceful_signal=signal.SIGINT)

    chunks: list[str] = []
    raw_tail: list[str] = []
    result_text = ""
    result_error = ""
    captured_cid = cid
    saw_success = False

    assert proc.stdout is not None
    deadline = time.monotonic() + self.settings.worker_timeout_sec
    for line in proc.stdout:
      if rw.cancel_requested:
        terminate_process_group(proc, graceful_signal=signal.SIGINT)
        return self.store.update_job(jid, status="cancelled", progress="Cancelled by user")
      if time.monotonic() > deadline:
        terminate_process_group(proc, graceful_signal=signal.SIGTERM)
        return self.store.update_job(
          jid, status="failed", progress="Timed out", error=f"Timed out after {int(self.settings.worker_timeout_sec)}s"
        )
      raw = line.strip()
      if not raw:
        continue
      try:
        evt = json.loads(raw)
      except Exception:
        raw_tail.append(raw)
        raw_tail = raw_tail[-15:]
        continue
      if not isinstance(evt, dict):
        continue

      top_cid = _normalize_uuid(evt.get("conversation_id"))
      if top_cid and top_cid != captured_cid:
        captured_cid = top_cid
        self.store.update_job(jid, conversation_id=captured_cid)

      ename = str(evt.get("event") or "")
      if ename == "step_update":
        su = evt.get("step_update") if isinstance(evt.get("step_update"), dict) else {}
        step_type = str(su.get("step_type") or "")
        if step_type == "tool":
          tname = str(su.get("tool_name") or "tool")
          self.store.update_job(jid, progress=f"Running {tname}")
        elif step_type == "agent_response":
          delta = su.get("text_delta")
          if isinstance(delta, str) and delta:
            chunks.append(delta)
      elif ename == "result":
        res = evt.get("result") if isinstance(evt.get("result"), dict) else {}
        status = str(res.get("status") or "").upper()
        if isinstance(res.get("response"), str) and res["response"].strip():
          result_text = res["response"]
        if status == "SUCCESS":
          saw_success = True
        elif status:
          result_error = str(res.get("error") or f"agy exited with status {status}")

    rc = proc.wait(timeout=10)
    final_output = (result_text or "".join(chunks) or "\n".join(raw_tail)).strip()
    if rw.cancel_requested:
      return self.store.update_job(jid, status="cancelled", progress="Cancelled by user", output_text=final_output)
    if NEEDS_INPUT_RE.search(final_output[-600:]):
      return self.store.update_job(
        jid,
        status="needs_input",
        progress="Waiting for confirmation",
        conversation_id=captured_cid or None,
        output_text=final_output,
      )
    if saw_success and rc == 0:
      return self.store.update_job(
        jid,
        status="complete",
        progress="Complete",
        conversation_id=captured_cid or None,
        output_text=final_output or "Task completed.",
      )
    err = result_error or f"Process exited with code {rc}"
    if RATE_LIMIT_RE.search(f"{err}\n{final_output}"):
      err = f"Rate limit or auth issue: {err}"
    return self.store.update_job(
      jid,
      status="failed",
      progress="Failed",
      conversation_id=captured_cid or None,
      output_text=final_output,
      error=err[:500],
    )

  def _run_codex_subprocess(self, rw: RunningWorker, job: dict[str, Any]) -> dict[str, Any] | None:
    jid = rw.job_id
    binary = find_codex_binary()
    if not binary:
      return self.store.update_job(jid, status="failed", progress="Missing codex binary", error="codex binary not found.")
    cmd = [binary, "exec", "--skip-git-repo-check", str(job["prompt"])]
    proc = subprocess.Popen(
      cmd,
      stdin=subprocess.DEVNULL,
      stdout=subprocess.PIPE,
      stderr=subprocess.STDOUT,
      text=True,
      cwd=str(job.get("repo_root") or self.settings.scan_root),
      bufsize=1,
      start_new_session=True,
    )
    with self._lock:
      rw.process = proc
    lines: list[str] = []
    assert proc.stdout is not None
    for line in proc.stdout:
      if rw.cancel_requested:
        terminate_process_group(proc, graceful_signal=signal.SIGTERM)
        return self.store.update_job(jid, status="cancelled", progress="Cancelled by user")
      lines.append(line)
      if len(lines) % 10 == 0:
        self.store.update_job(jid, progress=line.strip()[:120] or "Running codex")
    rc = proc.wait(timeout=10)
    out = "".join(lines).strip()
    if rc == 0:
      return self.store.update_job(jid, status="complete", progress="Complete", output_text=out or "Codex task finished.")
    return self.store.update_job(jid, status="failed", progress="Failed", output_text=out, error=f"codex exited {rc}")

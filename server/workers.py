"""Heavy terminal worker launcher (agy/codex) with isolated process groups and resume support."""

from __future__ import annotations

import json
import logging
import os
import re
import shutil
import signal
import subprocess
import sys
import threading
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable

from .config import REPO_ROOT, Settings
from .deeper_ai_config import get_deeper_ai_config, parse_model_selection
from .state import VoiceStateStore
from .topic_titles import extract_topic_output, topic_output_prompt

log = logging.getLogger(__name__)

UUID_RE = re.compile(r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$")
RATE_LIMIT_RE = re.compile(
  r"(rate limit|quota exceeded|too many requests|429|resource exhausted|usage limit|"
  r"insufficient quota|expired session|login required|unauthorized)",
  re.IGNORECASE,
)
NEEDS_INPUT_RE = re.compile(r"(NEEDS_INPUT:|\[y/N\]|\(y/n\)|overwrite .*?\?|confirm before)", re.IGNORECASE)


def _answer_only_prompt(prompt: str) -> str:
  return (
    "Answer the following Voice Cockpit request. Use a short, natural spoken answer and state any "
    "material uncertainty. Research only as needed to answer. Use read-only actions, and do not "
    "send messages, change files or settings, or execute the requested changes. If a necessary fact "
    "is missing, ask one focused question.\n\n"
    f"User request:\n{prompt}"
  )


def _model_display_name(model_id: str) -> str:
  model = model_id.lower()
  if model.startswith("claude-sonnet-5-5"):
    return "Claude Sonnet 5.5"
  if model.startswith("gemini-4-neon"):
    return "Gemini Neon"
  return model_id


def _agy_model_has_usage(model_id: str, *, timeout_s: float = 12.0) -> bool | None:
  """Return quota availability for an agy model, or None when usage cannot be read."""
  binary = find_agy_binary()
  if not binary:
    return None
  try:
    result = subprocess.run(
      [binary, "usage", "--json"],
      stdin=subprocess.DEVNULL,
      capture_output=True,
      text=True,
      timeout=timeout_s,
      check=False,
    )
    payload = json.loads(result.stdout)
    groups = payload.get("command", {}).get("data", {}).get("groups", [])
    model = model_id.lower()
    vendor = "claude" if model.startswith("claude-") else "gemini" if model.startswith("gemini-") else ""
    if not vendor or not isinstance(groups, list):
      return None
    for group in groups:
      if not isinstance(group, dict) or vendor not in str(group.get("name") or "").lower():
        continue
      buckets = group.get("buckets", [])
      fractions = [
        float(bucket["remaining_fraction"])
        for bucket in buckets
        if isinstance(bucket, dict)
        and not bucket.get("disabled")
        and bucket.get("remaining_fraction") is not None
      ] if isinstance(buckets, list) else []
      return all(value > 0 for value in fractions) if fractions else None
  except (AttributeError, OSError, ValueError, TypeError, subprocess.SubprocessError):
    return None
  return None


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


def find_codex_wrapper(configured: str = "") -> str:
  for raw in (
    os.environ.get("VOICE_CODEX_WRAPPER", "").strip(),
    str(configured or "").strip(),
    str(Path(__file__).resolve().parents[1] / "bin" / "codex_worker.py"),
  ):
    if not raw:
      continue
    p = Path(raw).expanduser()
    if p.is_file():
      return str(p)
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
    reasoning_effort: str = "",
    conversation_id: str = "",
    resume_last: bool = False,
    answer_only: bool = False,
  ) -> dict[str, Any]:
    clean_prompt = str(prompt or "").strip()
    if not clean_prompt:
      raise ValueError("Worker prompt cannot be empty")
    if answer_only:
      selected = (
        parse_model_selection(model_id, reasoning_effort)
        if str(model_id or "").strip()
        else get_deeper_ai_config(self.store, self.settings)
      )
      chosen_backend = selected["backend"]
      chosen_model = selected["model"]
      chosen_effort = selected["reasoning_effort"]
    else:
      chosen_backend = (backend or self.settings.default_worker_backend or "agy").lower()
      if chosen_backend not in {"agy", "codex"}:
        chosen_backend = "agy"
      if chosen_backend == "codex":
        req_model = str(model_id or "").strip()
        if req_model.lower().startswith(("gemini-", "claude-")):
          req_model = ""
        chosen_model = req_model or self.settings.default_codex_model
      else:
        chosen_model = model_id or self.settings.default_worker_model
      chosen_effort = str(reasoning_effort or self.settings.codex_reasoning_effort).strip().lower()
    resolved_repo = "" if answer_only else self._resolve_repo_root(repo_root)
    cid = "" if answer_only else _normalize_uuid(conversation_id)
    if not answer_only and not cid and resume_last:
      if chosen_backend == "codex":
        cid = _normalize_uuid(self.store.get_context("last_codex_conversation_id"))
      if not cid:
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
      reasoning_effort=chosen_effort,
      conversation_id=cid,
      status="running",
      answer_only=answer_only,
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
      reasoning_effort=str(existing.get("reasoning_effort") or ""),
      conversation_id=str(existing.get("conversation_id") or ""),
      answer_only=bool(existing.get("answer_only")),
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
          conversation_id=conv_id if conv_id and not job.get("answer_only") else None,
          output_text=output,
          error="" if final_status == "complete" else output[:500],
        )
      elif rw.backend == "codex":
        updated = self._run_codex_subprocess(rw, job)
      else:
        model_id = str(job.get("model_id") or self.settings.default_worker_model)
        if bool(job.get("answer_only")) and _agy_model_has_usage(model_id) is False:
          updated = self.store.update_job(
            jid,
            status="failed",
            progress="Selected model usage is exhausted",
            error=f"{model_id} usage is exhausted",
          )
        else:
          updated = self._run_agy_subprocess(rw, job)
      if (
        job.get("answer_only")
        and updated
        and str(updated.get("status") or "") == "failed"
        and not rw.cancel_requested
      ):
        updated = self._run_answer_fallback_chain(rw, job, updated)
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

    if updated:
      title, output = extract_topic_output(str(updated.get("output_text") or ""))
      if title:
        updated = self.store.update_job(jid, task_name=title, output_text=output, touch_progress=False)

    if updated and self._on_job_event is not None:
      try:
        self._on_job_event(updated, str(updated.get("status") or "complete"))
      except Exception:
        log.exception("on_job_event callback failed for %s", jid)

  def _run_answer_fallback_chain(
    self,
    rw: RunningWorker,
    job: dict[str, Any],
    primary_failure: dict[str, Any],
  ) -> dict[str, Any] | None:
    """Use available hosted models for answer-only jobs."""
    jid = rw.job_id
    fallback_models = [
      model.strip()
      for model in self.settings.answer_fallback_models.split(",")
      if model.strip()
    ]
    fallback_error = ""
    agy_binary_available = bool(find_agy_binary())
    for fallback_model in fallback_models:
      if str(job.get("backend") or "") == "agy" and fallback_model == str(job.get("model_id") or ""):
        continue
      model_label = _model_display_name(fallback_model)
      quota_available = _agy_model_has_usage(fallback_model)
      if quota_available is False:
        fallback_error = f"{fallback_model} usage is exhausted"
        continue
      if not agy_binary_available:
        fallback_error = "agy fallback CLI is unavailable"
        break
      self.store.update_job(jid, progress=f"Trying {model_label} fallback")
      fallback_job = {
        **job,
        "backend": "agy",
        "model_id": fallback_model,
        "reasoning_effort": "",
        "conversation_id": "",
      }
      alternate = self._run_agy_subprocess(rw, fallback_job)
      if rw.cancel_requested or (alternate and alternate.get("status") in {"cancelled", "needs_input"}):
        return alternate
      if alternate and alternate.get("status") == "complete" and str(alternate.get("output_text") or "").strip():
        response = str(alternate["output_text"]).strip()
        return self.store.update_job(
          jid,
          status="complete",
          progress=f"Answered with {model_label} fallback",
          output_text=f"This answer came from {model_label} after the primary model became unavailable.\n\n{response}",
          error="",
        )
      fallback_error = str((alternate or {}).get("error") or "Claude fallback did not return an answer")

    if rw.cancel_requested:
      return self.store.update_job(jid, status="cancelled", progress="Cancelled by user")

    details = "; ".join(
      item
      for item in (
        str(primary_failure.get("error") or ""),
        fallback_error,
        "no configured hosted answer model returned a response",
      )
      if item
    )
    return self.store.update_job(
      jid,
      status="failed",
      progress="All configured answer models unavailable",
      output_text="",
      error=details[:500],
    )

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
    answer_only = bool(job.get("answer_only"))
    cmd = [
      binary,
      "--model",
      str(job.get("model_id") or self.settings.default_worker_model),
      "--output-format",
      "stream-json",
      "--print-timeout",
      f"{max(30, int(self.settings.worker_timeout_sec))}s",
    ]
    if answer_only:
      effort = str(job.get("reasoning_effort") or "").strip()
      if effort:
        cmd.extend(["--effort", effort])
      cmd.extend(["--mode", "plan"])
    else:
      cmd.append("--dangerously-skip-permissions")
    cid = "" if answer_only else _normalize_uuid(job.get("conversation_id"))
    if cid:
      cmd.extend(["--conversation", cid])
    prompt = _answer_only_prompt(str(job["prompt"])) if answer_only else str(job["prompt"])
    prompt = topic_output_prompt(prompt)
    cmd.append(f"--print={prompt}")

    proc = subprocess.Popen(
      cmd,
      stdin=subprocess.DEVNULL,
      stdout=subprocess.PIPE,
      stderr=subprocess.STDOUT,
      text=True,
      cwd=str(REPO_ROOT if answer_only else (job.get("repo_root") or self.settings.scan_root)),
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
    if not answer_only and NEEDS_INPUT_RE.search(final_output[-600:]):
      return self.store.update_job(
        jid,
        status="needs_input",
        progress="Waiting for confirmation",
        conversation_id=captured_cid or None,
        output_text=final_output,
      )
    if saw_success and rc == 0:
      if answer_only and not final_output:
        return self.store.update_job(
          jid,
          status="failed",
          progress="Answer model returned no text",
          error="The selected AGY model completed without an answer.",
        )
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
    wrapper = find_codex_wrapper(self.settings.codex_worker_wrapper)
    binary = find_codex_binary()
    if not binary:
      return self.store.update_job(
        jid,
        status="failed",
        progress="Missing codex binary",
        error="codex binary not found.",
      )

    answer_only = bool(job.get("answer_only"))
    cwd = str(REPO_ROOT) if answer_only else str(job.get("repo_root") or self.settings.scan_root)
    cid = "" if answer_only else _normalize_uuid(job.get("conversation_id"))
    prompt = str(job["prompt"])
    sandbox = "read-only" if answer_only else self.settings.codex_sandbox
    reasoning_effort = str(job.get("reasoning_effort") or self.settings.codex_reasoning_effort).strip()
    if answer_only:
      prompt = _answer_only_prompt(prompt)
    prompt = topic_output_prompt(prompt)
    timeout_sec = max(30, int(self.settings.worker_timeout_sec))

    if not wrapper:
      # Fallback if wrapper script was removed.
      cmd = [binary, "exec", "--skip-git-repo-check"]
      model_id = str(job.get("model_id") or self.settings.default_codex_model or "").strip()
      if model_id:
        cmd[3:3] = ["--model", model_id]
      if reasoning_effort:
        cmd[3:3] = ["-c", f"model_reasoning_effort={reasoning_effort}"]
      if sandbox:
        cmd.extend(["--sandbox", sandbox])
      if answer_only:
        cmd.append("--ephemeral")
      cmd.extend(["--", prompt])
      proc = subprocess.Popen(
        cmd,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        cwd=cwd,
        bufsize=1,
        start_new_session=True,
      )
      with self._lock:
        rw.process = proc
        if rw.cancel_requested:
          terminate_process_group(proc, graceful_signal=signal.SIGTERM)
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

    cmd = [
      sys.executable,
      wrapper,
      "--output-format",
      "stream-json",
      "--cwd",
      cwd,
      "--timeout",
      str(timeout_sec),
      "--codex-bin",
      binary,
      "--prompt",
      "-",
    ]
    model_id = str(job.get("model_id") or self.settings.default_codex_model or "").strip()
    if model_id:
      cmd.extend(["--model", model_id])
    if reasoning_effort:
      cmd.extend(["--reasoning-effort", reasoning_effort])
    if sandbox:
      cmd.extend(["--sandbox", sandbox])
    if answer_only:
      cmd.append("--ephemeral")
    if cid:
      cmd.extend(["--conversation", cid])

    proc = subprocess.Popen(
      cmd,
      stdin=subprocess.PIPE,
      stdout=subprocess.PIPE,
      stderr=subprocess.PIPE,
      text=True,
      cwd=cwd,
      bufsize=1,
      start_new_session=True,
    )
    with self._lock:
      rw.process = proc
      if rw.cancel_requested:
        terminate_process_group(proc, graceful_signal=signal.SIGTERM)

    stderr_tail: list[str] = []

    def _drain_stderr() -> None:
      assert proc.stderr is not None
      try:
        for err_line in proc.stderr:
          cleaned = err_line.strip()
          if cleaned:
            stderr_tail.append(cleaned)
            if len(stderr_tail) > 25:
              del stderr_tail[:-25]
      except Exception:
        pass

    stderr_thread = threading.Thread(target=_drain_stderr, name=f"codex-err-{jid}", daemon=True)
    stderr_thread.start()

    assert proc.stdin is not None
    try:
      proc.stdin.write(prompt)
      if not prompt.endswith("\n"):
        proc.stdin.write("\n")
      proc.stdin.flush()
    except BrokenPipeError:
      pass
    finally:
      try:
        proc.stdin.close()
      except Exception:
        pass

    chunks: list[str] = []
    raw_tail: list[str] = []
    result_text = ""
    result_error = ""
    result_status = ""
    captured_cid = cid

    assert proc.stdout is not None
    deadline = time.monotonic() + self.settings.worker_timeout_sec + 15.0
    for line in proc.stdout:
      if rw.cancel_requested:
        terminate_process_group(proc, graceful_signal=signal.SIGTERM)
        return self.store.update_job(jid, status="cancelled", progress="Cancelled by user")
      if time.monotonic() > deadline:
        terminate_process_group(proc, graceful_signal=signal.SIGTERM)
        return self.store.update_job(
          jid,
          status="failed",
          progress="Timed out",
          error=f"Timed out after {timeout_sec}s",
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
      if not answer_only and top_cid and top_cid != captured_cid:
        captured_cid = top_cid
        self.store.update_job(jid, conversation_id=captured_cid)
        self.store.set_context("last_codex_conversation_id", captured_cid)

      ename = str(evt.get("event") or "")
      if ename == "step_update":
        su = evt.get("step_update") if isinstance(evt.get("step_update"), dict) else {}
        step_type = str(su.get("step_type") or "")
        if step_type == "tool":
          tname = str(su.get("tool_name") or "tool")
          self.store.update_job(jid, progress=f"Running {tname}"[:120])
        elif step_type == "agent_response":
          delta = su.get("text_delta")
          if isinstance(delta, str) and delta:
            chunks.append(delta)
      elif ename == "result":
        res = evt.get("result") if isinstance(evt.get("result"), dict) else {}
        result_status = str(res.get("status") or "").upper()
        if isinstance(res.get("response"), str) and res["response"].strip():
          result_text = res["response"]
        if isinstance(res.get("error"), str) and res["error"].strip():
          result_error = res["error"].strip()

    try:
      rc = proc.wait(timeout=10)
    except subprocess.TimeoutExpired:
      terminate_process_group(proc, graceful_signal=signal.SIGKILL)
      rc = proc.wait(timeout=5)
    stderr_thread.join(timeout=2.0)

    final_output = (result_text or "".join(chunks) or "\n".join(raw_tail)).strip()
    if captured_cid:
      self.store.set_context("last_codex_conversation_id", captured_cid)

    if rw.cancel_requested or result_status == "CANCELLED":
      return self.store.update_job(
        jid,
        status="cancelled",
        progress="Cancelled by user",
        conversation_id=captured_cid or None,
        output_text=final_output,
      )
    if not answer_only and (result_status == "NEEDS_INPUT" or NEEDS_INPUT_RE.search(final_output[-600:])):
      return self.store.update_job(
        jid,
        status="needs_input",
        progress="Waiting for confirmation",
        conversation_id=captured_cid or None,
        output_text=final_output,
      )
    if (
      (
        result_status == "SUCCESS"
        or (answer_only and result_status == "NEEDS_INPUT")
        or (not result_status and rc == 0)
      )
      and rc == 0
      and (final_output or not answer_only)
    ):
      return self.store.update_job(
        jid,
        status="complete",
        progress="Complete",
        conversation_id=captured_cid or None,
        output_text=final_output or "Codex task finished.",
      )
    err = (
      result_error
      or ("\n".join(stderr_tail[-5:]).strip())
      or ("Codex returned an empty answer." if answer_only and not final_output else f"codex exited {rc}")
    )
    if RATE_LIMIT_RE.search(f"{err}\n{final_output}") and not err.lower().startswith("rate limit"):
      err = f"Rate limit or auth issue: {err}"
    return self.store.update_job(
      jid,
      status="failed",
      progress="Failed",
      conversation_id=captured_cid or None,
      output_text=final_output,
      error=err[:500],
    )

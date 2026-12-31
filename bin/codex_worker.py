#!/usr/bin/env python3
"""Custom Codex AI worker wrapper for voice-cockpit.

Wraps the local OpenAI Codex CLI (`codex exec` / `codex exec resume`) behind a
stable, non-interactive interface with:
- Structured NDJSON (`stream-json`) event streaming compatible with voice-cockpit's
  WorkerManager (session IDs, tool progress updates, clean final response)
- Isolated stderr draining so optional MCP startup warnings never pollute TTS output
- Session resume via `--conversation <uuid>` or `--resume-last`
- Hard timeout enforcement (even on silent hangs) and process-group teardown on cancel
- Non-Codex model sanitization (e.g. ignores accidental Gemini model defaults)
- `--check` environment & authentication diagnostics
"""

from __future__ import annotations

import argparse
import collections
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path
from typing import Any

UUID_RE = re.compile(
  r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$"
)
RATE_LIMIT_RE = re.compile(
  r"(rate limit|quota exceeded|too many requests|429|resource exhausted|expired session|login required|unauthorized)",
  re.IGNORECASE,
)
NEEDS_INPUT_RE = re.compile(
  r"(NEEDS_INPUT:|\[y/N\]|\(y/n\)|overwrite .*?\?|confirm before)",
  re.IGNORECASE,
)
BENIGN_STDERR_RE = re.compile(
  r"(codex_mcp_startup|rmcp::transport::worker|MCP server unavailable)",
  re.IGNORECASE,
)
NON_CODEX_MODEL_PREFIXES = ("gemini-", "claude-", "llama", "mistral")


def _normalize_uuid(raw: Any) -> str:
  val = str(raw or "").strip()
  return val if UUID_RE.match(val) else ""


def find_codex_binary(explicit: str = "") -> str:
  """Locate the local Codex CLI executable."""
  candidates: list[str] = []
  for val in (
    explicit,
    os.environ.get("VOICE_CODEX_BIN", ""),
    os.environ.get("EIEL_CODEX_REAL_BIN", ""),
  ):
    cleaned = str(val or "").strip()
    if cleaned:
      candidates.append(cleaned)

  which_hit = shutil.which("codex")
  if which_hit:
    candidates.append(which_hit)

  candidates.extend(
    [
      "/usr/local/bin/codex",
      str(Path.home() / ".local" / "bin" / "codex"),
    ]
  )

  for cand in candidates:
    p = Path(cand).expanduser()
    if p.is_file() and os.access(p, os.X_OK):
      return str(p)
  return ""


def resolve_codex_model(requested: str = "", *, strict: bool = False) -> str:
  """Return a valid Codex model override, or empty string to use ~/.codex/config.toml."""
  for raw in (requested, os.environ.get("VOICE_CODEX_MODEL", "")):
    model = str(raw or "").strip()
    if not model:
      continue
    if not strict and model.lower().startswith(NON_CODEX_MODEL_PREFIXES):
      continue
    return model
  return ""


def terminate_process_group(
  proc: subprocess.Popen[Any],
  *,
  graceful_signal: int = signal.SIGTERM,
  grace_sec: float = 2.0,
) -> None:
  """Terminate a child process and its entire process group cleanly."""
  if proc.poll() is not None:
    return
  try:
    pgid = os.getpgid(proc.pid)
  except Exception:
    pgid = None
  for sig, wait_sec in ((graceful_signal, grace_sec), (signal.SIGTERM, 1.5), (signal.SIGKILL, 0.5)):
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


def _summarize_shell_command(command: str) -> str:
  text = " ".join(str(command or "").strip().split())
  for prefix in ("/bin/bash -lc ", "bash -lc ", "/bin/sh -c ", "sh -c "):
    if text.startswith(prefix):
      text = text[len(prefix) :].strip()
      if len(text) >= 2 and text[0] == text[-1] and text[0] in {"'", '"'}:
        text = text[1:-1].strip()
      break
  if len(text) > 72:
    text = text[:69].rstrip() + "..."
  return text or "command"


def _describe_codex_item(item: dict[str, Any]) -> str | None:
  itype = str(item.get("type") or "").strip()
  if itype == "command_execution":
    return f"shell: {_summarize_shell_command(str(item.get('command') or ''))}"
  if itype == "tool_call":
    tool = str(item.get("tool") or item.get("name") or "tool").strip()
    return tool or "tool"
  if itype == "mcp_tool_call":
    server = str(item.get("server") or "").strip()
    tool = str(item.get("tool") or item.get("name") or "mcp").strip()
    return f"mcp:{server}/{tool}" if server else f"mcp:{tool}"
  if itype == "file_change":
    changes = item.get("changes")
    if isinstance(changes, list) and changes:
      first = changes[0]
      if isinstance(first, dict) and first.get("path"):
        return f"edit: {Path(str(first['path'])).name}"
    return "file_change"
  if itype == "web_search":
    query = str(item.get("query") or "").strip()
    return f"web_search: {query[:48]}" if query else "web_search"
  return None


def _read_codex_config_summary() -> dict[str, str]:
  cfg_path = Path.home() / ".codex" / "config.toml"
  out: dict[str, str] = {}
  if not cfg_path.is_file():
    return out
  try:
    for line in cfg_path.read_text(encoding="utf-8", errors="ignore").splitlines():
      stripped = line.strip()
      if not stripped or stripped.startswith("#") or stripped.startswith("["):
        if stripped.startswith("["):
          break
        continue
      for key in ("model", "model_reasoning_effort", "sandbox_mode", "approval_policy"):
        m = re.match(rf'^{key}\s*=\s*"([^"]+)"', stripped)
        if m:
          out[key] = m.group(1)
  except Exception:
    pass
  return out


def inspect_environment(explicit_bin: str = "") -> dict[str, Any]:
  """Inspect local Codex CLI, auth state, and OpenAI API availability (never exposes secrets)."""
  codex_bin = find_codex_binary(explicit_bin)
  cli_version = ""
  login_status = ""
  cli_authenticated = False

  if codex_bin:
    try:
      v = subprocess.run(
        [codex_bin, "--version"],
        capture_output=True,
        text=True,
        timeout=5,
        check=False,
      )
      cli_version = (v.stdout or v.stderr).strip().splitlines()[0] if (v.stdout or v.stderr).strip() else ""
    except Exception:
      pass
    try:
      st = subprocess.run(
        [codex_bin, "login", "status"],
        capture_output=True,
        text=True,
        timeout=5,
        check=False,
      )
      login_status = (st.stdout or st.stderr).strip()
      cli_authenticated = st.returncode == 0 and bool(login_status)
    except Exception:
      pass

  auth_mode = ""
  auth_json_has_api_key = False
  auth_path = Path.home() / ".codex" / "auth.json"
  if auth_path.is_file():
    try:
      auth_obj = json.loads(auth_path.read_text(encoding="utf-8"))
      if isinstance(auth_obj, dict):
        auth_mode = str(auth_obj.get("auth_mode") or "")
        auth_json_has_api_key = bool(auth_obj.get("OPENAI_API_KEY"))
    except Exception:
      pass

  env_api_key = bool(os.environ.get("OPENAI_API_KEY", "").strip())
  try:
    import importlib.util

    openai_sdk_installed = bool(importlib.util.find_spec("openai"))
  except Exception:
    openai_sdk_installed = False

  cfg_summary = _read_codex_config_summary()
  return {
    "ok": bool(codex_bin and (cli_authenticated or env_api_key or auth_json_has_api_key)),
    "codex_cli_available": bool(codex_bin),
    "codex_bin": codex_bin,
    "codex_version": cli_version,
    "cli_authenticated": cli_authenticated,
    "login_status": login_status,
    "auth_mode": auth_mode,
    "openai_api_key_set": env_api_key or auth_json_has_api_key,
    "openai_python_sdk_installed": openai_sdk_installed,
    "config_defaults": cfg_summary,
  }


def build_codex_command(
  *,
  codex_bin: str,
  cwd: Path,
  last_message_file: Path,
  model: str = "",
  conversation_id: str = "",
  resume_last: bool = False,
  sandbox: str = "",
  reasoning_effort: str = "",
  ephemeral: bool = False,
  skip_git_repo_check: bool = True,
  dangerously_bypass: bool = False,
  extra_add_dirs: list[str] | None = None,
) -> tuple[list[str], bool]:
  """Build the `codex exec` or `codex exec resume` command list.

  Prompt text is always supplied via stdin (`-`) so complex multiline prompts
  and flag-like text never collide with CLI argument parsing.
  """
  cid = _normalize_uuid(conversation_id)
  is_resume = bool(cid or resume_last)

  if is_resume:
    cmd = [codex_bin, "exec", "resume", "--json", "-o", str(last_message_file)]
  else:
    cmd = [codex_bin, "exec", "--json", "-o", str(last_message_file), "-C", str(cwd)]

  if skip_git_repo_check:
    cmd.append("--skip-git-repo-check")
  if ephemeral:
    cmd.append("--ephemeral")
  if model:
    cmd.extend(["-m", model])
  if not is_resume and sandbox:
    cmd.extend(["-s", sandbox])
  if reasoning_effort:
    cmd.extend(["-c", f"model_reasoning_effort={reasoning_effort}"])
  if dangerously_bypass:
    cmd.append("--dangerously-bypass-approvals-and-sandbox")
  if not is_resume and extra_add_dirs:
    for d in extra_add_dirs:
      cleaned = str(d or "").strip()
      if cleaned:
        cmd.extend(["--add-dir", cleaned])

  if is_resume:
    if cid:
      cmd.extend([cid, "-"])
    else:
      # With --last, omit positional PROMPT so clap never parses "-" as SESSION_ID;
      # codex exec resume reads the prompt from piped stdin when PROMPT is omitted.
      cmd.append("--last")
  else:
    cmd.append("-")
  return cmd, is_resume


def _emit_stream_event(output_format: str, payload: dict[str, Any]) -> None:
  if output_format == "stream-json":
    sys.stdout.write(json.dumps(payload, ensure_ascii=False, separators=(",", ":")) + "\n")
    sys.stdout.flush()


def _select_meaningful_stderr(stderr_lines: list[str]) -> str:
  meaningful = [ln for ln in stderr_lines if ln and not BENIGN_STDERR_RE.search(ln)]
  chosen = meaningful[-10:] if meaningful else stderr_lines[-10:]
  return "\n".join(chosen).strip()


def run_codex_worker(args: argparse.Namespace) -> int:
  t0 = time.monotonic()
  output_format = str(args.output_format or "stream-json")

  codex_bin = find_codex_binary(args.codex_bin or "")
  if not codex_bin:
    err = "codex binary not found on PATH or standard locations."
    result = {
      "status": "ERROR",
      "response": "",
      "error": err,
      "exit_code": 127,
      "usage": {},
      "duration_ms": round((time.monotonic() - t0) * 1000.0, 2),
    }
    _finish_output(output_format, "", result)
    return 127

  prompt = _load_prompt(args)
  if not prompt:
    err = "Worker prompt cannot be empty."
    result = {
      "status": "ERROR",
      "response": "",
      "error": err,
      "exit_code": 2,
      "usage": {},
      "duration_ms": round((time.monotonic() - t0) * 1000.0, 2),
    }
    _finish_output(output_format, "", result)
    return 2

  cwd = Path(args.cwd or os.getcwd()).expanduser().resolve()
  if not cwd.is_dir():
    cwd = Path.home().resolve()

  model = resolve_codex_model(args.model or "", strict=bool(args.strict_model))
  sandbox = str(args.sandbox or os.environ.get("VOICE_CODEX_SANDBOX", "")).strip()
  reasoning_effort = str(
    args.reasoning_effort or os.environ.get("VOICE_CODEX_REASONING_EFFORT", "")
  ).strip()
  timeout_sec = max(5.0, float(args.timeout or 3600.0))

  tmp_fd, tmp_path_str = tempfile.mkstemp(prefix="voice_codex_last_", suffix=".txt")
  os.close(tmp_fd)
  last_msg_path = Path(tmp_path_str)

  cmd, is_resume = build_codex_command(
    codex_bin=codex_bin,
    cwd=cwd,
    last_message_file=last_msg_path,
    model=model,
    conversation_id=args.conversation or "",
    resume_last=bool(args.resume_last),
    sandbox=sandbox,
    reasoning_effort=reasoning_effort,
    ephemeral=bool(args.ephemeral),
    skip_git_repo_check=bool(args.skip_git_repo_check),
    dangerously_bypass=bool(args.dangerously_bypass),
    extra_add_dirs=list(args.add_dir or []),
  )

  _emit_stream_event(
    output_format,
    {
      "event": "init",
      "backend": "codex",
      "codex_bin": codex_bin,
      "cwd": str(cwd),
      "model": model or "(config-default)",
      "resumed": is_resume,
    },
  )

  cancel_event = threading.Event()
  timeout_event = threading.Event()
  cancel_signal_num = 0
  proc_holder: list[subprocess.Popen[str] | None] = [None]
  proc_lock = threading.Lock()

  def _handle_signal(signum: int, _frame: Any) -> None:
    nonlocal cancel_signal_num
    cancel_signal_num = signum
    cancel_event.set()
    with proc_lock:
      p = proc_holder[0]
    if p is not None:
      threading.Thread(
        target=terminate_process_group,
        args=(p,),
        kwargs={"graceful_signal": signal.SIGTERM},
        daemon=True,
      ).start()

  prev_sigint = signal.getsignal(signal.SIGINT)
  prev_sigterm = signal.getsignal(signal.SIGTERM)
  signal.signal(signal.SIGINT, _handle_signal)
  signal.signal(signal.SIGTERM, _handle_signal)

  def _on_timeout() -> None:
    timeout_event.set()
    with proc_lock:
      p = proc_holder[0]
    if p is not None:
      terminate_process_group(p, graceful_signal=signal.SIGTERM)

  timer = threading.Timer(timeout_sec, _on_timeout)
  timer.daemon = True

  captured_cid = _normalize_uuid(args.conversation)
  stderr_tail: collections.deque[str] = collections.deque(maxlen=80)
  raw_stdout_tail: collections.deque[str] = collections.deque(maxlen=25)
  agent_messages: list[str] = []
  final_answer_text = ""
  turn_error = ""
  usage: dict[str, Any] = {}
  seen_tool_item_ids: set[str] = set()
  rc = 1

  try:
    proc = subprocess.Popen(
      cmd,
      stdin=subprocess.PIPE,
      stdout=subprocess.PIPE,
      stderr=subprocess.PIPE,
      text=True,
      cwd=str(cwd),
      bufsize=1,
      start_new_session=True,
    )
    with proc_lock:
      proc_holder[0] = proc
    timer.start()

    if cancel_event.is_set():
      terminate_process_group(proc, graceful_signal=signal.SIGTERM)

    def _drain_stderr() -> None:
      assert proc.stderr is not None
      try:
        for err_line in proc.stderr:
          cleaned = err_line.strip()
          if cleaned:
            stderr_tail.append(cleaned)
      except Exception:
        pass

    stderr_thread = threading.Thread(target=_drain_stderr, name="codex-stderr-drain", daemon=True)
    stderr_thread.start()

    # Feed prompt via stdin and close immediately so Codex starts processing.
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

    assert proc.stdout is not None
    for line in proc.stdout:
      if cancel_event.is_set() or timeout_event.is_set():
        break
      raw = line.strip()
      if not raw:
        continue
      try:
        evt = json.loads(raw)
      except Exception:
        raw_stdout_tail.append(raw)
        continue
      if not isinstance(evt, dict):
        continue

      etype = str(evt.get("type") or "").strip()
      if etype == "thread.started":
        tid = _normalize_uuid(evt.get("thread_id"))
        if tid:
          captured_cid = tid
          _emit_stream_event(
            output_format,
            {"event": "session", "conversation_id": captured_cid},
          )
      elif etype in {"item.started", "item.updated", "item.completed"}:
        item = evt.get("item") if isinstance(evt.get("item"), dict) else {}
        item_id = str(item.get("id") or "")
        item_type = str(item.get("type") or "")

        if item_type == "agent_message":
          text = str(item.get("text") or "").strip()
          if text and etype == "item.completed":
            agent_messages.append(text)
            if str(item.get("phase") or "") == "final_answer":
              final_answer_text = text
            _emit_stream_event(
              output_format,
              {
                "event": "step_update",
                "conversation_id": captured_cid,
                "step_update": {
                  "step_type": "agent_response",
                  "text_delta": text,
                },
              },
            )
        elif item_type == "error":
          emsg = str(item.get("message") or item.get("text") or "").strip()
          if emsg:
            turn_error = emsg
        else:
          tool_label = _describe_codex_item(item)
          if tool_label and (etype == "item.started" or item_id not in seen_tool_item_ids):
            if item_id:
              seen_tool_item_ids.add(item_id)
            _emit_stream_event(
              output_format,
              {
                "event": "step_update",
                "conversation_id": captured_cid,
                "step_update": {
                  "step_type": "tool",
                  "tool_name": tool_label,
                  "raw_type": item_type,
                },
              },
            )
      elif etype == "turn.completed":
        if isinstance(evt.get("usage"), dict):
          usage = evt["usage"]
      elif etype == "turn.failed":
        err_obj = evt.get("error")
        if isinstance(err_obj, dict):
          turn_error = str(err_obj.get("message") or "").strip() or turn_error
        elif isinstance(err_obj, str):
          turn_error = err_obj.strip() or turn_error
      elif etype == "error":
        emsg = str(evt.get("message") or "").strip()
        if emsg:
          turn_error = emsg

    try:
      rc = proc.wait(timeout=10)
    except subprocess.TimeoutExpired:
      terminate_process_group(proc, graceful_signal=signal.SIGKILL)
      rc = proc.wait(timeout=5)
    stderr_thread.join(timeout=2.0)
  finally:
    timer.cancel()
    signal.signal(signal.SIGINT, prev_sigint)
    signal.signal(signal.SIGTERM, prev_sigterm)

    file_last_message = ""
    try:
      if last_msg_path.is_file():
        file_last_message = last_msg_path.read_text(encoding="utf-8", errors="replace").strip()
    except Exception:
      pass
    try:
      last_msg_path.unlink(missing_ok=True)
    except Exception:
      pass

  duration_ms = round((time.monotonic() - t0) * 1000.0, 2)
  response_text = (
    final_answer_text
    or file_last_message
    or (agent_messages[-1] if agent_messages else "")
    or "\n".join(raw_stdout_tail).strip()
  ).strip()
  stderr_diag = _select_meaningful_stderr(list(stderr_tail))

  if cancel_event.is_set():
    exit_code = 130 if cancel_signal_num == signal.SIGINT else 143
    result = {
      "status": "CANCELLED",
      "response": response_text,
      "error": "Cancelled by user",
      "exit_code": exit_code,
      "usage": usage,
      "duration_ms": duration_ms,
    }
    _finish_output(output_format, captured_cid, result)
    return exit_code

  if timeout_event.is_set():
    result = {
      "status": "ERROR",
      "response": response_text,
      "error": f"Codex worker timed out after {int(timeout_sec)}s",
      "exit_code": 124,
      "usage": usage,
      "duration_ms": duration_ms,
    }
    _finish_output(output_format, captured_cid, result)
    return 124

  if rc == 0 and not turn_error:
    if response_text and NEEDS_INPUT_RE.search(response_text[-600:]):
      status = "NEEDS_INPUT"
    else:
      status = "SUCCESS"
    result = {
      "status": status,
      "response": response_text or "Codex task finished.",
      "error": "",
      "exit_code": 0,
      "usage": usage,
      "duration_ms": duration_ms,
    }
    _finish_output(output_format, captured_cid, result)
    return 0

  err_detail = turn_error or stderr_diag or f"codex exited with code {rc}"
  if RATE_LIMIT_RE.search(f"{err_detail}\n{response_text}"):
    err_detail = f"Rate limit or auth issue: {err_detail}"
  exit_code = rc if rc != 0 else 1
  result = {
    "status": "ERROR",
    "response": response_text,
    "error": err_detail[:800],
    "exit_code": exit_code,
    "usage": usage,
    "duration_ms": duration_ms,
  }
  _finish_output(output_format, captured_cid, result)
  return exit_code


def _load_prompt(args: argparse.Namespace) -> str:
  if args.prompt_file:
    return Path(args.prompt_file).expanduser().read_text(encoding="utf-8").strip()
  raw = args.prompt if args.prompt is not None else args.positional_prompt
  if raw is not None and raw != "-":
    return str(raw).strip()
  if not sys.stdin.isatty():
    return sys.stdin.read().strip()
  return ""


def _finish_output(output_format: str, conversation_id: str, result: dict[str, Any]) -> None:
  if output_format == "stream-json":
    _emit_stream_event(
      output_format,
      {
        "event": "result",
        "conversation_id": conversation_id,
        "result": result,
      },
    )
  elif output_format == "json":
    payload = {"conversation_id": conversation_id, **result}
    sys.stdout.write(json.dumps(payload, ensure_ascii=False, indent=2) + "\n")
    sys.stdout.flush()
  else:
    text = str(result.get("response") or "").strip()
    if text:
      sys.stdout.write(text + "\n")
      sys.stdout.flush()
    err = str(result.get("error") or "").strip()
    if err and result.get("status") not in {"SUCCESS", "NEEDS_INPUT"}:
      sys.stderr.write(err + "\n")
      sys.stderr.flush()


def build_arg_parser() -> argparse.ArgumentParser:
  parser = argparse.ArgumentParser(
    prog="codex_worker.py",
    description="Custom Codex AI worker wrapper for voice-cockpit.",
  )
  parser.add_argument(
    "positional_prompt",
    nargs="?",
    default=None,
    help="Task prompt (or '-' to read from stdin).",
  )
  parser.add_argument("--prompt", default=None, help="Task prompt text (or '-' to read from stdin).")
  parser.add_argument("--prompt-file", default=None, help="Read task prompt from a file.")
  parser.add_argument("--cwd", "-C", default="", help="Working directory for the Codex worker.")
  parser.add_argument("--model", "-m", default="", help="Optional Codex model override.")
  parser.add_argument(
    "--strict-model",
    action="store_true",
    help="Pass --model verbatim without filtering non-Codex prefixes.",
  )
  parser.add_argument(
    "--conversation",
    default="",
    help="Resume an existing Codex thread UUID via `codex exec resume`.",
  )
  parser.add_argument(
    "--resume-last",
    action="store_true",
    help="Resume the most recent Codex thread via `codex exec resume --last`.",
  )
  parser.add_argument(
    "--sandbox",
    "-s",
    choices=("", "read-only", "workspace-write", "danger-full-access"),
    default="",
    help="Optional Codex sandbox policy for new threads.",
  )
  parser.add_argument(
    "--reasoning-effort",
    choices=("", "low", "medium", "high", "xhigh", "max", "ultra", "persistent"),
    default="",
    help="Optional Codex reasoning effort override.",
  )
  parser.add_argument(
    "--add-dir",
    action="append",
    default=[],
    help="Additional writable directory for Codex (repeatable).",
  )
  parser.add_argument(
    "--timeout",
    type=float,
    default=3600.0,
    help="Hard timeout in seconds before killing the Codex process group.",
  )
  parser.add_argument(
    "--output-format",
    choices=("stream-json", "json", "text"),
    default="stream-json",
    help="Output mode (default: stream-json for voice-cockpit WorkerManager).",
  )
  parser.add_argument(
    "--ephemeral",
    action="store_true",
    help="Do not persist Codex session files to disk.",
  )
  parser.add_argument(
    "--skip-git-repo-check",
    action=argparse.BooleanOptionalAction,
    default=True,
    help="Allow running Codex outside a Git repository (default: true).",
  )
  parser.add_argument(
    "--dangerously-bypass",
    action="store_true",
    help="Forward --dangerously-bypass-approvals-and-sandbox to Codex.",
  )
  parser.add_argument("--codex-bin", default="", help="Explicit path to codex executable.")
  parser.add_argument(
    "--check",
    action="store_true",
    help="Inspect local Codex CLI / OpenAI API availability and exit.",
  )
  return parser


def main(argv: list[str] | None = None) -> int:
  parser = build_arg_parser()
  args = parser.parse_args(argv)
  if args.check:
    info = inspect_environment(args.codex_bin or "")
    if args.output_format == "text":
      status = "READY" if info["ok"] else "UNAVAILABLE"
      print(
        f"Codex Worker: {status} | cli={info['codex_bin'] or 'missing'} "
        f"({info['codex_version'] or 'unknown'}) | auth={info['login_status'] or 'none'} "
        f"| api_key={'yes' if info['openai_api_key_set'] else 'no'}"
      )
    else:
      print(json.dumps(info, ensure_ascii=False, indent=2))
    return 0 if info["ok"] else 1
  return run_codex_worker(args)


if __name__ == "__main__":
  raise SystemExit(main())

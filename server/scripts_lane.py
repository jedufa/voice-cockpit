"""Whitelisted deterministic Lane B scripts with explicit safety tiers."""

from __future__ import annotations

import os
import subprocess
import time
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Callable

from .state import VoiceStateStore


@dataclass(frozen=True)
class ScriptResult:
  ok: bool
  summary: str
  details: dict[str, Any]


@dataclass(frozen=True)
class ScriptSpec:
  name: str
  description: str
  safety_tier: str  # safe | undo_5s | hard_yn
  handler: Callable[[dict[str, Any], "ScriptContext"], ScriptResult]


@dataclass
class ScriptContext:
  store: VoiceStateStore
  scan_root: Path
  started_at: float
  active_workers_count: Callable[[], int]


class ScriptRegistry:
  """Deterministic local scripts invoked by Lane B (and gated by safety_tier)."""

  def __init__(self, ctx: ScriptContext) -> None:
    self.ctx = ctx
    self._scripts: dict[str, ScriptSpec] = {}
    self._register_defaults()

  def _register_defaults(self) -> None:
    self.register(
      ScriptSpec(
        name="server_status",
        description="Check server uptime, CPU load, free RAM, active workers, and inbox backlog.",
        safety_tier="safe",
        handler=_script_server_status,
      )
    )
    self.register(
      ScriptSpec(
        name="list_repos",
        description="List git repositories discovered under the home directory.",
        safety_tier="safe",
        handler=_script_list_repos,
      )
    )
    self.register(
      ScriptSpec(
        name="git_status_all",
        description="Check git branch and dirty file counts across repositories or one named repo.",
        safety_tier="safe",
        handler=_script_git_status,
      )
    )
    self.register(
      ScriptSpec(
        name="read_file_excerpt",
        description="Read a short safe excerpt of a file under the home directory.",
        safety_tier="safe",
        handler=_script_read_file_excerpt,
      )
    )
    self.register(
      ScriptSpec(
        name="inbox_summary",
        description="Summarize pending inbox items in one breath.",
        safety_tier="safe",
        handler=_script_inbox_summary,
      )
    )
    self.register(
      ScriptSpec(
        name="time_check",
        description="Report the current local date and time.",
        safety_tier="safe",
        handler=_script_time_check,
      )
    )
    self.register(
      ScriptSpec(
        name="deploy_staging",
        description="Dry-run staging deploy (medium-risk, 5-second undo window).",
        safety_tier="undo_5s",
        handler=_script_deploy_staging,
      )
    )
    self.register(
      ScriptSpec(
        name="external_action_demo",
        description="Dry-run external send/delete action (high-risk, hard Y/N confirmation).",
        safety_tier="hard_yn",
        handler=_script_external_action_demo,
      )
    )

  def register(self, spec: ScriptSpec) -> None:
    self._scripts[spec.name] = spec

  def get(self, name: str) -> ScriptSpec | None:
    return self._scripts.get(name)

  def catalog(self) -> list[dict[str, str]]:
    return [
      {
        "name": s.name,
        "description": s.description,
        "safety_tier": s.safety_tier,
      }
      for s in self._scripts.values()
    ]

  def execute(self, name: str, args: dict[str, Any] | None = None) -> ScriptResult:
    spec = self._scripts.get(name)
    if spec is None:
      return ScriptResult(ok=False, summary=f"Unknown script {name}.", details={})
    try:
      return spec.handler(args or {}, self.ctx)
    except Exception as exc:
      return ScriptResult(ok=False, summary=f"Script {name} failed: {exc}", details={"error": str(exc)})


def discover_repos(scan_root: Path, limit: int = 30) -> list[Path]:
  if not scan_root.is_dir():
    return []
  found: list[Path] = []
  try:
    for child in sorted(scan_root.iterdir()):
      if child.is_dir() and not child.name.startswith(".") and (child / ".git").exists():
        found.append(child)
        if len(found) >= limit:
          break
  except OSError:
    return []
  return found


def _read_mem_available_gb() -> tuple[float, float]:
  try:
    info: dict[str, int] = {}
    for line in Path("/proc/meminfo").read_text(encoding="utf-8").splitlines():
      parts = line.split()
      if len(parts) >= 2:
        info[parts[0].rstrip(":")] = int(parts[1])
    total = info.get("MemTotal", 0) / (1024 * 1024)
    avail = info.get("MemAvailable", 0) / (1024 * 1024)
    return avail, total
  except Exception:
    return 0.0, 0.0


def _script_server_status(_args: dict[str, Any], ctx: ScriptContext) -> ScriptResult:
  uptime_min = max(0, int((time.time() - ctx.started_at) / 60))
  load1, load5, _ = os.getloadavg() if hasattr(os, "getloadavg") else (0.0, 0.0, 0.0)
  avail_gb, total_gb = _read_mem_available_gb()
  workers = ctx.active_workers_count()
  pending = ctx.store.count_pending_inbox()
  mem_text = f"{avail_gb:.0f} of {total_gb:.0f} gigabytes RAM free" if total_gb > 0 else "RAM status unavailable"
  summary = (
    f"Server is healthy, up {uptime_min} minutes. Load is {load1:.1f}. "
    f"{mem_text}. {workers} worker{'s' if workers != 1 else ''} running, "
    f"{pending} inbox item{'s' if pending != 1 else ''} waiting."
  )
  return ScriptResult(
    ok=True,
    summary=summary,
    details={
      "uptime_min": uptime_min,
      "load_1m": round(load1, 2),
      "load_5m": round(load5, 2),
      "mem_avail_gb": round(avail_gb, 1),
      "mem_total_gb": round(total_gb, 1),
      "active_workers": workers,
      "pending_inbox": pending,
    },
  )


def _script_list_repos(_args: dict[str, Any], ctx: ScriptContext) -> ScriptResult:
  repos = [p.name for p in discover_repos(ctx.scan_root)]
  if not repos:
    return ScriptResult(ok=True, summary="No git repositories found.", details={"repos": []})
  sample = ", ".join(repos[:8])
  extra = f", and {len(repos) - 8} more" if len(repos) > 8 else ""
  return ScriptResult(
    ok=True,
    summary=f"Found {len(repos)} repositories, including {sample}{extra}.",
    details={"repos": repos},
  )


def _script_git_status(args: dict[str, Any], ctx: ScriptContext) -> ScriptResult:
  target = str(args.get("repo") or "").strip().lower()
  repos = discover_repos(ctx.scan_root, limit=40)
  if target:
    matched = [r for r in repos if target in r.name.lower()]
    if not matched:
      return ScriptResult(ok=False, summary=f"I could not find a repo matching {target}.", details={})
    repos = matched[:3]

  dirty: list[str] = []
  details: list[dict[str, Any]] = []
  for repo in repos:
    try:
      cp = subprocess.run(
        ["git", "-C", str(repo), "status", "--porcelain"],
        capture_output=True,
        text=True,
        timeout=3,
        check=False,
      )
      changed = [ln for ln in cp.stdout.splitlines() if ln.strip()]
      branch_cp = subprocess.run(
        ["git", "-C", str(repo), "branch", "--show-current"],
        capture_output=True,
        text=True,
        timeout=2,
        check=False,
      )
      branch = branch_cp.stdout.strip() or "detached"
      if changed:
        dirty.append(f"{repo.name} has {len(changed)} changes on {branch}")
      details.append({"repo": repo.name, "branch": branch, "dirty_count": len(changed)})
    except Exception:
      continue

  if not dirty:
    msg = "All checked repositories are clean." if len(repos) > 1 else f"{repos[0].name} is clean."
  else:
    top = ". ".join(dirty[:5])
    more = f" Plus {len(dirty) - 5} more dirty repos." if len(dirty) > 5 else ""
    msg = f"{len(dirty)} dirty repos. {top}.{more}"
  return ScriptResult(ok=True, summary=msg, details={"repos": details})


def _script_read_file_excerpt(args: dict[str, Any], ctx: ScriptContext) -> ScriptResult:
  raw_path = str(args.get("path") or "").strip()
  if not raw_path:
    return ScriptResult(ok=False, summary="No file path was provided.", details={})
  candidate = Path(raw_path).expanduser()
  if not candidate.is_absolute():
    candidate = ctx.scan_root / candidate
  resolved = candidate.resolve()
  root_resolved = ctx.scan_root.resolve()
  if not str(resolved).startswith(str(root_resolved) + os.sep):
    return ScriptResult(ok=False, summary="Access denied outside the home directory.", details={})
  if not resolved.is_file():
    return ScriptResult(ok=False, summary=f"File not found: {resolved.name}.", details={})
  max_lines = min(40, max(1, int(args.get("lines") or 12)))
  lines = resolved.read_text(encoding="utf-8", errors="replace").splitlines()[:max_lines]
  excerpt = " ".join(ln.strip() for ln in lines if ln.strip())[:400]
  return ScriptResult(
    ok=True,
    summary=f"Excerpt from {resolved.name}: {excerpt or 'empty file'}",
    details={"path": str(resolved), "lines": lines},
  )


def _script_inbox_summary(_args: dict[str, Any], ctx: ScriptContext) -> ScriptResult:
  items = ctx.store.list_inbox_items(include_archived=False, limit=10)
  if not items:
    return ScriptResult(ok=True, summary="Your inbox is clear.", details={"count": 0, "items": []})
  if len(items) == 1:
    item = items[0]
    return ScriptResult(
      ok=True,
      summary=f"One item waiting: {item['headline']}",
      details={"count": 1, "items": [dict(item)]},
    )
  names = ", ".join(item["task_name"] for item in items[:4])
  extra = f", and {len(items) - 4} more" if len(items) > 4 else ""
  return ScriptResult(
    ok=True,
    summary=f"{len(items)} items waiting: {names}{extra}. Say next or read it.",
    details={"count": len(items), "items": [dict(i) for i in items]},
  )


def _script_time_check(_args: dict[str, Any], _ctx: ScriptContext) -> ScriptResult:
  now = datetime.now()
  return ScriptResult(
    ok=True,
    summary=f"It is {now.strftime('%I:%M %p').lstrip('0')} on {now.strftime('%A, %B %d')}.",
    details={"iso": now.isoformat()},
  )


def _script_deploy_staging(args: dict[str, Any], _ctx: ScriptContext) -> ScriptResult:
  target = str(args.get("target") or "staging").strip()
  return ScriptResult(
    ok=True,
    summary=f"Staging deploy dry-run completed for {target}.",
    details={"target": target, "dry_run": True},
  )


def _script_external_action_demo(args: dict[str, Any], _ctx: ScriptContext) -> ScriptResult:
  target = str(args.get("target") or "external action").strip()
  return ScriptResult(
    ok=True,
    summary=f"Confirmed dry-run completed for {target}.",
    details={"target": target, "dry_run": True},
  )

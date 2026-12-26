"""Whitelisted deterministic Lane B scripts with explicit safety tiers."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import time
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Callable
from urllib.error import HTTPError, URLError
from urllib.request import urlopen

from .state import VoiceStateStore

SERVICE_PREFIXES = ("voice-cockpit", "agy-mobile")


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
        name="active_repos",
        description="Rank repositories currently being worked on by dirty changes and latest commit time.",
        safety_tier="safe",
        handler=_script_active_repos,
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
        name="recent_commits",
        description="Read the latest git commits for a named repo or the most recently active repo.",
        safety_tier="safe",
        handler=_script_recent_commits,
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
        name="worker_status",
        description="Summarize running workers and the latest finished or failed worker job.",
        safety_tier="safe",
        handler=_script_worker_status,
      )
    )
    self.register(
      ScriptSpec(
        name="running_services",
        description="Check systemd user services for Voice Cockpit and AGY mobile.",
        safety_tier="safe",
        handler=_script_running_services,
      )
    )
    self.register(
      ScriptSpec(
        name="disk_and_gpu",
        description="Check free disk space and GPU temperature and VRAM usage.",
        safety_tier="safe",
        handler=_script_disk_and_gpu,
      )
    )
    self.register(
      ScriptSpec(
        name="agy_quota",
        description="Check remaining account quota percentages via agy usage.",
        safety_tier="safe",
        handler=_script_agy_quota,
      )
    )
    self.register(
      ScriptSpec(
        name="mail_status",
        description="Check Project Manager Proton SMTP mail status.",
        safety_tier="safe",
        handler=_script_mail_status,
      )
    )
    self.register(
      ScriptSpec(
        name="send_email",
        description="Send an email through the configured helper. The recipient 'myself' uses the configured default recipient.",
        safety_tier="hard_yn",
        handler=_script_send_email,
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


def discover_repos(scan_root: Path, limit: int = 40) -> list[Path]:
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


def _load_project_labels() -> dict[str, str]:
  labels: dict[str, str] = {}
  projects_file = os.environ.get("VOICE_PROJECTS_JSON", "").strip()
  if not projects_file:
    return labels
  try:
    data = json.loads(Path(projects_file).expanduser().read_text(encoding="utf-8"))
    for proj in data.get("projects") or []:
      if not isinstance(proj, dict):
        continue
      root = str(proj.get("root") or "").strip()
      name = str(proj.get("name") or "").strip()
      slug = Path(root).name.lower() if root else str(proj.get("id") or "").lower()
      if slug and name:
        labels[slug] = name
  except Exception:
    pass
  return labels


def _inspect_repos_activity(scan_root: Path, limit: int = 40) -> list[dict[str, Any]]:
  labels = _load_project_labels()
  rows: list[dict[str, Any]] = []
  for repo in discover_repos(scan_root, limit=limit):
    try:
      status_cp = subprocess.run(
        ["git", "-C", str(repo), "status", "--porcelain"],
        capture_output=True,
        text=True,
        timeout=3,
        check=False,
      )
      dirty_count = sum(1 for ln in status_cp.stdout.splitlines() if ln.strip())
      branch_cp = subprocess.run(
        ["git", "-C", str(repo), "branch", "--show-current"],
        capture_output=True,
        text=True,
        timeout=2,
        check=False,
      )
      branch = branch_cp.stdout.strip() or "detached"
      log_cp = subprocess.run(
        ["git", "-C", str(repo), "log", "-1", "--format=%ct|%cr|%s"],
        capture_output=True,
        text=True,
        timeout=2,
        check=False,
      )
      commit_ts = 0
      commit_rel = ""
      commit_subj = ""
      raw_log = log_cp.stdout.strip()
      if raw_log and "|" in raw_log:
        parts = raw_log.split("|", 2)
        commit_ts = int(parts[0]) if parts[0].isdigit() else 0
        commit_rel = parts[1].strip() if len(parts) > 1 else ""
        commit_subj = parts[2].strip() if len(parts) > 2 else ""
      rows.append(
        {
          "repo": repo.name,
          "label": labels.get(repo.name.lower(), repo.name),
          "branch": branch,
          "dirty_count": dirty_count,
          "commit_ts": commit_ts,
          "commit_rel": commit_rel,
          "commit_subj": commit_subj,
        }
      )
    except Exception:
      continue
  rows.sort(key=lambda r: (1 if r["dirty_count"] > 0 else 0, r["commit_ts"]), reverse=True)
  return rows


def discover_active_repo_names(scan_root: Path, limit: int = 12) -> list[str]:
  """Return top active repository names for Front-Desk AI context."""
  try:
    return [str(r["repo"]) for r in _inspect_repos_activity(scan_root, limit=30)[:limit]]
  except Exception:
    return [p.name for p in discover_repos(scan_root, limit=limit)]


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


def _fetch_mail_status() -> dict[str, Any]:
  url = os.environ.get("VOICE_MAIL_STATUS_URL", "").strip()
  if not url:
    raise ValueError("Set VOICE_MAIL_STATUS_URL to enable mail status checks")
  with urlopen(url, timeout=4) as resp:
    return json.loads(resp.read().decode("utf-8"))


def resolve_email_recipient(raw_to: Any) -> str:
  if isinstance(raw_to, list):
    items = [str(x).strip() for x in raw_to if str(x).strip()]
    if items:
      return resolve_email_recipient(items[0])
    return os.environ.get("VOICE_OWNER_EMAIL", "").strip()
  clean = str(raw_to or "").strip()
  if not clean or clean.lower() in {"me", "myself", "my mail", "owner", "self", "my email"}:
    return os.environ.get("VOICE_OWNER_EMAIL", "").strip()
  return clean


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


def _script_active_repos(_args: dict[str, Any], ctx: ScriptContext) -> ScriptResult:
  ranked = _inspect_repos_activity(ctx.scan_root, limit=40)
  if not ranked:
    return ScriptResult(ok=True, summary="No git repositories found.", details={"repos": []})
  top = ranked[:6]
  phrases: list[str] = []
  for r in top:
    dirty = r["dirty_count"]
    rel = r["commit_rel"]
    if dirty > 0:
      phrases.append(f"{r['repo']} on {r['branch']} with {dirty} change{'s' if dirty != 1 else ''}")
    elif rel:
      phrases.append(f"{r['repo']} updated {rel}")
    else:
      phrases.append(r["repo"])
  summary = "Your most active repos right now are " + ", ".join(phrases) + "."
  return ScriptResult(ok=True, summary=summary, details={"repos": top})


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


def _script_recent_commits(args: dict[str, Any], ctx: ScriptContext) -> ScriptResult:
  target = str(args.get("repo") or "").strip().lower()
  limit = max(1, min(10, int(args.get("limit") or 5)))
  repo_path: Path | None = None
  if target:
    matches = [r for r in discover_repos(ctx.scan_root, limit=40) if target in r.name.lower()]
    if not matches:
      return ScriptResult(ok=False, summary=f"I could not find a repo matching {target}.", details={})
    repo_path = matches[0]
  else:
    ranked = _inspect_repos_activity(ctx.scan_root, limit=40)
    if not ranked:
      return ScriptResult(ok=False, summary="No git repositories found.", details={})
    repo_path = ctx.scan_root / ranked[0]["repo"]

  cp = subprocess.run(
    ["git", "-C", str(repo_path), "log", f"-n{limit}", "--format=%s (%cr)"],
    capture_output=True,
    text=True,
    timeout=4,
    check=False,
  )
  lines = [ln.strip() for ln in cp.stdout.splitlines() if ln.strip()]
  if not lines:
    return ScriptResult(ok=True, summary=f"No commits found in {repo_path.name}.", details={"repo": repo_path.name, "commits": []})
  spoken = "; ".join(lines[:5])
  return ScriptResult(
    ok=True,
    summary=f"Latest commits in {repo_path.name}: {spoken}.",
    details={"repo": repo_path.name, "commits": lines},
  )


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


def _script_worker_status(_args: dict[str, Any], ctx: ScriptContext) -> ScriptResult:
  jobs = ctx.store.list_jobs(limit=5)
  running = [j for j in jobs if j.get("status") == "running"]
  if running:
    names = ", ".join(str(j["task_name"]) for j in running[:3])
    return ScriptResult(
      ok=True,
      summary=f"{len(running)} worker{'s' if len(running) != 1 else ''} running: {names}.",
      details={"running": running, "recent": jobs},
    )
  if not jobs:
    return ScriptResult(ok=True, summary="No workers running and no recent jobs.", details={"running": [], "recent": []})
  latest = jobs[0]
  return ScriptResult(
    ok=True,
    summary=f"No workers running. Latest job was {latest['task_name']}, status {latest['status']}.",
    details={"running": [], "recent": jobs},
  )


def _script_running_services(_args: dict[str, Any], _ctx: ScriptContext) -> ScriptResult:
  cp = subprocess.run(
    ["systemctl", "--user", "list-units", "--type=service", "--all", "--no-pager", "--plain"],
    capture_output=True,
    text=True,
    timeout=4,
    check=False,
  )
  active: list[str] = []
  unhealthy: list[str] = []
  for raw in cp.stdout.splitlines():
    parts = raw.split()
    if len(parts) < 4:
      continue
    unit, _load, active_state, sub_state = parts[0], parts[1], parts[2], parts[3]
    if not unit.endswith(".service"):
      continue
    name = unit[:-8]
    if not any(name.startswith(p) for p in SERVICE_PREFIXES):
      continue
    if active_state == "active" and sub_state == "running":
      active.append(name)
    elif active_state in {"failed", "inactive", "activating"}:
      unhealthy.append(f"{name} is {active_state}")
  if not active and not unhealthy:
    return ScriptResult(ok=True, summary="No tracked project services were found.", details={"active": [], "unhealthy": []})
  if unhealthy:
    issues = ", ".join(unhealthy[:5])
    return ScriptResult(
      ok=True,
      summary=f"{len(active)} project services active. Issues: {issues}.",
      details={"active": active, "unhealthy": unhealthy},
    )
  return ScriptResult(
    ok=True,
    summary=f"All {len(active)} tracked project services are running cleanly.",
    details={"active": active, "unhealthy": []},
  )


def _script_disk_and_gpu(_args: dict[str, Any], _ctx: ScriptContext) -> ScriptResult:
  parts: list[str] = []
  details: dict[str, Any] = {}
  paths = [("root", Path("/"))]
  extra_path = os.environ.get("VOICE_EXTRA_DISK_PATH", "").strip()
  if extra_path:
    paths.append(("additional storage", Path(extra_path).expanduser()))
  for label, path in paths:
    if not path.exists():
      continue
    usage = shutil.disk_usage(path)
    free_gb = usage.free / (1024**3)
    total_gb = usage.total / (1024**3)
    details[label] = {"free_gb": round(free_gb, 1), "total_gb": round(total_gb, 1)}
    parts.append(f"{free_gb:.0f} gigabytes free on {label}")

  try:
    cp = subprocess.run(
      [
        "nvidia-smi",
        "--query-gpu=name,temperature.gpu,memory.used,memory.total,utilization.gpu",
        "--format=csv,noheader,nounits",
      ],
      capture_output=True,
      text=True,
      timeout=3,
      check=False,
    )
    line = cp.stdout.strip().splitlines()[0] if cp.stdout.strip() else ""
    if cp.returncode == 0 and line:
      cols = [c.strip() for c in line.split(",")]
      if len(cols) >= 5:
        name, temp, used, total, util = cols[:5]
        details["gpu"] = {"name": name, "temp_c": temp, "mem_used_mb": used, "mem_total_mb": total, "util_pct": util}
        parts.append(f"GPU at {temp} degrees, {used} of {total} megabytes VRAM used")
  except Exception:
    pass

  return ScriptResult(ok=True, summary=". ".join(parts) + "." if parts else "Disk and GPU stats unavailable.", details=details)


def _script_agy_quota(_args: dict[str, Any], _ctx: ScriptContext) -> ScriptResult:
  cp = subprocess.run(
    ["agy", "usage", "--json"],
    stdin=subprocess.DEVNULL,
    capture_output=True,
    text=True,
    timeout=10,
    check=False,
  )
  if cp.returncode != 0:
    return ScriptResult(ok=False, summary="Could not read AGY quota right now.", details={"stderr": cp.stderr[:200]})
  raw = cp.stdout.strip()
  data = json.loads(raw[raw.find("{") : raw.rfind("}") + 1])
  cmd = data.get("command") if isinstance(data.get("command"), dict) else {}
  payload = cmd.get("data") if isinstance(cmd.get("data"), dict) else data
  groups = payload.get("groups") if isinstance(payload.get("groups"), list) else []
  bits: list[str] = []
  for grp in groups[:4]:
    if not isinstance(grp, dict):
      continue
    gname = str(grp.get("name") or "").strip()
    buckets = grp.get("buckets") if isinstance(grp.get("buckets"), list) else []
    if not buckets:
      continue
    first = buckets[0]
    frac = float(first.get("remaining_fraction") or 0.0)
    bits.append(f"{gname} {round(frac * 100)} percent left")
  if not bits:
    return ScriptResult(ok=True, summary="AGY quota data is empty.", details=payload)
  return ScriptResult(ok=True, summary="Quota status: " + ", ".join(bits) + ".", details={"groups": groups})


def _script_mail_status(_args: dict[str, Any], _ctx: ScriptContext) -> ScriptResult:
  try:
    st = _fetch_mail_status()
  except (HTTPError, URLError, Exception) as exc:
    return ScriptResult(ok=False, summary=f"Project Manager mail service is unreachable: {exc}.", details={"error": str(exc)})
  ready = (
    st.get("provider") == "proton"
    and st.get("host") == "smtp.protonmail.ch"
    and st.get("port") == 587
    and bool(st.get("configured"))
    and bool(st.get("auth_configured"))
  )
  dry_run = bool(st.get("dry_run"))
  sender = str(st.get("from") or "")
  if ready and not dry_run:
    msg = f"Mail is ready via Proton SMTP from {sender}, live sending enabled."
  elif ready and dry_run:
    msg = f"Mail is configured via Proton SMTP from {sender}, currently in dry run mode."
  else:
    msg = "Mail is not fully configured for Proton SMTP right now."
  return ScriptResult(ok=ready, summary=msg, details=st)


def _script_send_email(args: dict[str, Any], ctx: ScriptContext) -> ScriptResult:
  to_addr = resolve_email_recipient(args.get("to"))
  if not to_addr:
    return ScriptResult(ok=False, summary="Specify a recipient or configure a default email address.", details={})
  subject = str(args.get("subject") or "").strip()
  body = str(args.get("text") or args.get("body") or "").strip()
  use_last_inbox = bool(args.get("use_last_inbox", False))

  if use_last_inbox or not body:
    items = ctx.store.list_inbox_items(include_archived=True, limit=1)
    if items:
      latest = items[0]
      if not body:
        body = str(latest.get("full_text") or latest.get("briefing_text") or "").strip()
      if not subject:
        subject = f"Voice Cockpit: {latest.get('task_name', 'Update')}"
  if not subject:
    subject = "Voice Cockpit Update"
  if not body:
    return ScriptResult(ok=False, summary="Cannot send an empty email. Tell me what to include.", details={})

  try:
    st = _fetch_mail_status()
  except Exception as exc:
    return ScriptResult(ok=False, summary=f"Mail status check failed: {exc}.", details={"error": str(exc)})
  if (
    st.get("provider") != "proton"
    or st.get("host") != "smtp.protonmail.ch"
    or st.get("port") != 587
    or not st.get("configured")
    or not st.get("auth_configured")
  ):
    return ScriptResult(ok=False, summary="Mail send refused: Proton SMTP is not ready.", details=st)

  mail_command = os.environ.get("VOICE_SEND_MAIL_BIN", "").strip()
  mail_bin = shutil.which(os.path.expanduser(mail_command)) if mail_command else None
  if not mail_bin:
    return ScriptResult(ok=False, summary="Configure an executable send mail helper.", details={})

  cp = subprocess.run(
    [mail_bin, "--to", to_addr, "--subject", subject, "--text", body],
    stdin=subprocess.DEVNULL,
    capture_output=True,
    text=True,
    timeout=25,
    check=False,
  )
  if cp.returncode != 0:
    detail = (cp.stderr or cp.stdout or f"exit {cp.returncode}").strip()[:180]
    return ScriptResult(ok=False, summary=f"Email failed: {detail}", details={"stderr": cp.stderr, "stdout": cp.stdout})
  try:
    resp = json.loads(cp.stdout) if cp.stdout.strip().startswith("{") else {"raw": cp.stdout.strip()}
  except Exception:
    resp = {"raw": cp.stdout.strip()}
  return ScriptResult(
    ok=True,
    summary=f"Email submitted to {to_addr} with subject {subject}.",
    details={"to": to_addr, "subject": subject, "response": resp},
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

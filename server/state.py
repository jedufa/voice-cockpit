"""Thread-safe SQLite WAL state store for voice-cockpit."""

from __future__ import annotations

import contextlib
import json
import sqlite3
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


def utc_now_iso() -> str:
  return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


class VoiceStateStore:
  """Durable SQLite WAL store for inbox, worker jobs, confirmations, captures, and flight recorder."""

  def __init__(self, db_path: Path) -> None:
    self.db_path = Path(db_path).expanduser().resolve()
    self.db_path.parent.mkdir(parents=True, exist_ok=True)
    self._lock = threading.RLock()
    self._init_db()

  @contextlib.contextmanager
  def _connect(self, *, init_wal: bool = False):
    conn = sqlite3.connect(str(self.db_path), timeout=15.0)
    conn.row_factory = sqlite3.Row
    try:
      conn.execute("PRAGMA busy_timeout=15000")
      if init_wal:
        conn.execute("PRAGMA journal_mode=WAL")
      conn.execute("PRAGMA synchronous=NORMAL")
      conn.execute("PRAGMA foreign_keys=ON")
      with conn:
        yield conn
    finally:
      conn.close()

  def _init_db(self) -> None:
    with self._lock, self._connect(init_wal=True) as conn:
      conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS inbox_items (
          id INTEGER PRIMARY KEY AUTOINCREMENT,
          job_id TEXT NOT NULL DEFAULT '',
          task_name TEXT NOT NULL,
          headline TEXT NOT NULL,
          briefing_text TEXT NOT NULL,
          full_text TEXT NOT NULL,
          audio_path TEXT NOT NULL DEFAULT '',
          status TEXT NOT NULL DEFAULT 'pending',
          priority TEXT NOT NULL DEFAULT 'normal',
          thread_id TEXT NOT NULL DEFAULT '',
          conversation_id TEXT NOT NULL DEFAULT '',
          created_at TEXT NOT NULL,
          updated_at TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_inbox_status ON inbox_items(status, id);

        CREATE TABLE IF NOT EXISTS worker_jobs (
          job_id TEXT PRIMARY KEY,
          capture_id TEXT NOT NULL DEFAULT '',
          task_name TEXT NOT NULL,
          prompt TEXT NOT NULL,
          repo_root TEXT NOT NULL DEFAULT '',
          backend TEXT NOT NULL DEFAULT 'agy',
          model_id TEXT NOT NULL DEFAULT '',
          reasoning_effort TEXT NOT NULL DEFAULT '',
          answer_only INTEGER NOT NULL DEFAULT 0,
          conversation_id TEXT NOT NULL DEFAULT '',
          status TEXT NOT NULL DEFAULT 'queued',
          progress TEXT NOT NULL DEFAULT '',
          last_progress_at REAL NOT NULL,
          output_text TEXT NOT NULL DEFAULT '',
          error TEXT NOT NULL DEFAULT '',
          alerted_stall INTEGER NOT NULL DEFAULT 0,
          created_at TEXT NOT NULL,
          updated_at TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_jobs_status ON worker_jobs(status, created_at);

        CREATE TABLE IF NOT EXISTS pending_confirmations (
          action_id TEXT PRIMARY KEY,
          task_name TEXT NOT NULL,
          action_json TEXT NOT NULL,
          prompt_text TEXT NOT NULL,
          mode TEXT NOT NULL,
          status TEXT NOT NULL DEFAULT 'pending',
          expires_at REAL NOT NULL,
          created_at TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_confirm_status ON pending_confirmations(status, expires_at);

        CREATE TABLE IF NOT EXISTS captures (
          capture_id TEXT PRIMARY KEY,
          source TEXT NOT NULL DEFAULT 'live',
          transcript TEXT NOT NULL DEFAULT '',
          phone_state_json TEXT NOT NULL DEFAULT '{}',
          decision_json TEXT NOT NULL DEFAULT '{}',
          status TEXT NOT NULL DEFAULT 'received',
          created_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS flight_recorder (
          id INTEGER PRIMARY KEY AUTOINCREMENT,
          capture_id TEXT NOT NULL DEFAULT '',
          transcript TEXT NOT NULL DEFAULT '',
          phone_state_json TEXT NOT NULL DEFAULT '{}',
          lane TEXT NOT NULL DEFAULT '',
          actions_json TEXT NOT NULL DEFAULT '[]',
          stt_ms REAL NOT NULL DEFAULT 0.0,
          router_ms REAL NOT NULL DEFAULT 0.0,
          tts_first_ms REAL NOT NULL DEFAULT 0.0,
          total_ms REAL NOT NULL DEFAULT 0.0,
          audio_path TEXT NOT NULL DEFAULT '',
          error TEXT NOT NULL DEFAULT '',
          created_at REAL NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_flight_created ON flight_recorder(created_at DESC);

        CREATE TABLE IF NOT EXISTS context_kv (
          key TEXT PRIMARY KEY,
          value TEXT NOT NULL,
          updated_at TEXT NOT NULL
        );
        """
      )
      columns = {row["name"] for row in conn.execute("PRAGMA table_info(worker_jobs)")}
      if "answer_only" not in columns:
        conn.execute("ALTER TABLE worker_jobs ADD COLUMN answer_only INTEGER NOT NULL DEFAULT 0")
      if "reasoning_effort" not in columns:
        conn.execute("ALTER TABLE worker_jobs ADD COLUMN reasoning_effort TEXT NOT NULL DEFAULT ''")

  # --- Context KV (implicit task/inbox context) ---

  def set_context(self, key: str, value: str) -> None:
    now = utc_now_iso()
    with self._lock, self._connect() as conn:
      conn.execute(
        """
        INSERT INTO context_kv (key, value, updated_at) VALUES (?, ?, ?)
        ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at
        """,
        (key, str(value), now),
      )

  def get_context(self, key: str, default: str = "") -> str:
    with self._lock, self._connect() as conn:
      row = conn.execute("SELECT value FROM context_kv WHERE key = ?", (key,)).fetchone()
      return str(row["value"]) if row else default

  def get_active_context(self) -> dict[str, Any]:
    return {
      "last_announced_item_id": self.get_context("last_announced_item_id"),
      "last_active_job_id": self.get_context("last_active_job_id"),
      "last_conversation_id": self.get_context("last_conversation_id"),
      "last_repo_root": self.get_context("last_repo_root"),
      "last_transcript": self.get_context("last_transcript"),
      "last_lane": self.get_context("last_lane"),
      "last_actions_json": self.get_context("last_actions_json", "[]"),
    }

  # --- Idempotent captures ---

  def register_capture(
    self,
    capture_id: str,
    *,
    source: str = "live",
    phone_state: dict[str, Any] | None = None,
  ) -> tuple[bool, dict[str, Any]]:
    """Register a capture_id. Returns (is_new, row_dict)."""
    cid = str(capture_id or "").strip() or f"cap_{uuid.uuid4().hex[:16]}"
    now = utc_now_iso()
    state_json = json.dumps(phone_state or {}, ensure_ascii=False, separators=(",", ":"))
    with self._lock, self._connect() as conn:
      existing = conn.execute("SELECT * FROM captures WHERE capture_id = ?", (cid,)).fetchone()
      if existing is not None:
        return False, self._capture_row(existing)
      conn.execute(
        """
        INSERT INTO captures (capture_id, source, transcript, phone_state_json, decision_json, status, created_at)
        VALUES (?, ?, '', ?, '{}', 'received', ?)
        """,
        (cid, source, state_json, now),
      )
      row = conn.execute("SELECT * FROM captures WHERE capture_id = ?", (cid,)).fetchone()
      return True, self._capture_row(row)

  def get_capture(self, capture_id: str) -> dict[str, Any] | None:
    if not capture_id:
      return None
    with self._lock, self._connect() as conn:
      row = conn.execute("SELECT * FROM captures WHERE capture_id = ?", (capture_id,)).fetchone()
      return self._capture_row(row) if row else None

  def complete_capture(
    self,
    capture_id: str,
    *,
    transcript: str,
    decision: dict[str, Any],
    status: str = "complete",
  ) -> None:
    decision_json = json.dumps(decision, ensure_ascii=False, separators=(",", ":"))
    with self._lock, self._connect() as conn:
      conn.execute(
        """
        UPDATE captures
        SET transcript = ?, decision_json = ?, status = ?
        WHERE capture_id = ?
        """,
        (transcript, decision_json, status, capture_id),
      )

  @staticmethod
  def _capture_row(row: sqlite3.Row) -> dict[str, Any]:
    return {
      "capture_id": str(row["capture_id"]),
      "source": str(row["source"]),
      "transcript": str(row["transcript"]),
      "phone_state": _safe_json_obj(row["phone_state_json"]),
      "decision": _safe_json_obj(row["decision_json"]),
      "status": str(row["status"]),
      "created_at": str(row["created_at"]),
    }

  # --- Worker jobs ---

  def create_job(
    self,
    *,
    job_id: str | None = None,
    capture_id: str = "",
    task_name: str,
    prompt: str,
    repo_root: str = "",
    backend: str = "agy",
    model_id: str = "",
    reasoning_effort: str = "",
    conversation_id: str = "",
    status: str = "queued",
    answer_only: bool = False,
  ) -> dict[str, Any]:
    jid = job_id or f"job_{uuid.uuid4().hex[:12]}"
    now = utc_now_iso()
    mono_epoch = time.time()
    with self._lock, self._connect() as conn:
      conn.execute(
        """
        INSERT INTO worker_jobs
          (job_id, capture_id, task_name, prompt, repo_root, backend, model_id, reasoning_effort, conversation_id, answer_only,
           status, progress, last_progress_at, output_text, error, alerted_stall, created_at, updated_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'Queued', ?, '', '', 0, ?, ?)
        """,
        (jid, capture_id, task_name, prompt, repo_root, backend, model_id, reasoning_effort, conversation_id,
         int(answer_only), status, mono_epoch, now, now),
      )
      row = conn.execute("SELECT * FROM worker_jobs WHERE job_id = ?", (jid,)).fetchone()
    if not answer_only:
      self.set_context("last_active_job_id", jid)
      if repo_root:
        self.set_context("last_repo_root", repo_root)
      if conversation_id:
        self.set_context("last_conversation_id", conversation_id)
    return dict(row)

  def update_job(
    self,
    job_id: str,
    *,
    status: str | None = None,
    progress: str | None = None,
    task_name: str | None = None,
    conversation_id: str | None = None,
    output_text: str | None = None,
    error: str | None = None,
    alerted_stall: bool | None = None,
    touch_progress: bool = True,
  ) -> dict[str, Any] | None:
    fields: list[str] = ["updated_at = ?"]
    params: list[Any] = [utc_now_iso()]
    if task_name is not None:
      fields.append("task_name = ?")
      params.append(task_name)
    if status is not None:
      fields.append("status = ?")
      params.append(status)
    if progress is not None:
      fields.append("progress = ?")
      params.append(progress[:300])
    if touch_progress:
      fields.append("last_progress_at = ?")
      params.append(time.time())
      if alerted_stall is None:
        fields.append("alerted_stall = 0")
    if conversation_id is not None:
      fields.append("conversation_id = ?")
      params.append(conversation_id)
    if output_text is not None:
      fields.append("output_text = ?")
      params.append(output_text)
    if error is not None:
      fields.append("error = ?")
      params.append(error)
    if alerted_stall is not None:
      fields.append("alerted_stall = ?")
      params.append(1 if alerted_stall else 0)
    params.append(job_id)

    with self._lock, self._connect() as conn:
      conn.execute(f"UPDATE worker_jobs SET {', '.join(fields)} WHERE job_id = ?", params)
      row = conn.execute("SELECT * FROM worker_jobs WHERE job_id = ?", (job_id,)).fetchone()
    if row and conversation_id:
      self.set_context("last_conversation_id", conversation_id)
    return dict(row) if row else None

  def get_job(self, job_id: str) -> dict[str, Any] | None:
    with self._lock, self._connect() as conn:
      row = conn.execute("SELECT * FROM worker_jobs WHERE job_id = ?", (job_id,)).fetchone()
      return dict(row) if row else None

  def list_jobs(self, *, status: str | None = None, limit: int = 50) -> list[dict[str, Any]]:
    with self._lock, self._connect() as conn:
      if status:
        rows = conn.execute(
          "SELECT * FROM worker_jobs WHERE status = ? ORDER BY created_at DESC LIMIT ?",
          (status, limit),
        ).fetchall()
      else:
        rows = conn.execute(
          "SELECT * FROM worker_jobs ORDER BY created_at DESC LIMIT ?",
          (limit,),
        ).fetchall()
      return [dict(r) for r in rows]

  def recover_orphaned_jobs(self) -> int:
    now = utc_now_iso()
    with self._lock, self._connect() as conn:
      cur = conn.execute(
        """
        UPDATE worker_jobs
        SET status = 'failed',
            progress = 'Interrupted by server restart',
            error = 'Server restarted while job was running.',
            updated_at = ?
        WHERE status IN ('queued', 'running')
        """,
        (now,),
      )
      conn.execute(
        "UPDATE captures SET status = 'failed' WHERE status = 'received'"
      )
      return int(cur.rowcount or 0)

  # --- Inbox items ---

  def create_inbox_item(
    self,
    *,
    job_id: str = "",
    task_name: str,
    headline: str,
    briefing_text: str,
    full_text: str,
    audio_path: str = "",
    priority: str = "normal",
    status: str = "pending",
    thread_id: str = "",
    conversation_id: str = "",
  ) -> dict[str, Any]:
    now = utc_now_iso()
    with self._lock, self._connect() as conn:
      cur = conn.execute(
        """
        INSERT INTO inbox_items
          (job_id, task_name, headline, briefing_text, full_text, audio_path, status,
           priority, thread_id, conversation_id, created_at, updated_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
          job_id,
          task_name,
          headline[:120],
          briefing_text,
          full_text,
          audio_path,
          status,
          priority if priority in {"normal", "high"} else "normal",
          thread_id,
          conversation_id,
          now,
          now,
        ),
      )
      item_id = int(cur.lastrowid or 0)
      row = conn.execute("SELECT * FROM inbox_items WHERE id = ?", (item_id,)).fetchone()
      return dict(row)

  def get_inbox_item(self, item_id: int) -> dict[str, Any] | None:
    with self._lock, self._connect() as conn:
      row = conn.execute("SELECT * FROM inbox_items WHERE id = ?", (int(item_id),)).fetchone()
      return dict(row) if row else None

  def list_inbox_items(self, *, include_archived: bool = False, limit: int = 50) -> list[dict[str, Any]]:
    with self._lock, self._connect() as conn:
      if include_archived:
        rows = conn.execute(
          "SELECT * FROM inbox_items ORDER BY id DESC LIMIT ?", (limit,)
        ).fetchall()
      else:
        rows = conn.execute(
          "SELECT * FROM inbox_items WHERE status != 'archived' ORDER BY CASE priority WHEN 'high' THEN 0 ELSE 1 END, id ASC LIMIT ?",
          (limit,),
        ).fetchall()
      return [dict(r) for r in rows]

  def next_pending_inbox_item(self, *, include_announced: bool = False) -> dict[str, Any] | None:
    with self._lock, self._connect() as conn:
      row = conn.execute(
        """
        SELECT * FROM inbox_items WHERE status IN ('pending', ?)
        ORDER BY CASE priority WHEN 'high' THEN 0 ELSE 1 END, id ASC LIMIT 1
        """,
        ("announced" if include_announced else "pending",),
      ).fetchone()
      return dict(row) if row else None

  def update_inbox_status(self, item_id: int, status: str) -> dict[str, Any] | None:
    if status not in {"pending", "announced", "playing", "archived"}:
      raise ValueError(f"Invalid inbox status: {status}")
    now = utc_now_iso()
    with self._lock, self._connect() as conn:
      conn.execute(
        "UPDATE inbox_items SET status = ?, updated_at = ? WHERE id = ?",
        (status, now, int(item_id)),
      )
      row = conn.execute("SELECT * FROM inbox_items WHERE id = ?", (int(item_id),)).fetchone()
    if row and status in {"announced", "playing"}:
      self.set_context("last_announced_item_id", str(item_id))
      if row["conversation_id"]:
        self.set_context("last_conversation_id", str(row["conversation_id"]))
    return dict(row) if row else None

  def update_inbox_audio_path(self, item_id: int, audio_path: str) -> None:
    now = utc_now_iso()
    with self._lock, self._connect() as conn:
      conn.execute(
        "UPDATE inbox_items SET audio_path = ?, updated_at = ? WHERE id = ?",
        (audio_path, now, int(item_id)),
      )

  def count_pending_inbox(self) -> int:
    with self._lock, self._connect() as conn:
      row = conn.execute(
        "SELECT COUNT(*) FROM inbox_items WHERE status != 'archived'"
      ).fetchone()
      return int(row[0] if row else 0)

  # --- Pending confirmations (Safety Gate) ---

  def create_confirmation(
    self,
    *,
    task_name: str,
    action: dict[str, Any],
    prompt_text: str,
    mode: str,
    ttl_sec: float = 15.0,
  ) -> dict[str, Any]:
    action_id = f"act_{uuid.uuid4().hex[:10]}"
    now_iso = utc_now_iso()
    expires_at = time.time() + max(1.0, ttl_sec)
    action_json = json.dumps(action, ensure_ascii=False, separators=(",", ":"))
    clean_mode = mode if mode in {"hard_yn", "undo_5s"} else "hard_yn"
    with self._lock, self._connect() as conn:
      conn.execute(
        """
        INSERT INTO pending_confirmations
          (action_id, task_name, action_json, prompt_text, mode, status, expires_at, created_at)
        VALUES (?, ?, ?, ?, ?, 'pending', ?, ?)
        """,
        (action_id, task_name, action_json, prompt_text, clean_mode, expires_at, now_iso),
      )
      row = conn.execute(
        "SELECT * FROM pending_confirmations WHERE action_id = ?", (action_id,)
      ).fetchone()
      return self._confirm_row(row)

  def get_confirmation(self, action_id: str) -> dict[str, Any] | None:
    with self._lock, self._connect() as conn:
      row = conn.execute(
        "SELECT * FROM pending_confirmations WHERE action_id = ?", (action_id,)
      ).fetchone()
      return self._confirm_row(row) if row else None

  def get_latest_pending_confirmation(self) -> dict[str, Any] | None:
    now = time.time()
    with self._lock, self._connect() as conn:
      conn.execute(
        "UPDATE pending_confirmations SET status = 'expired' WHERE status = 'pending' AND expires_at < ?",
        (now,),
      )
      row = conn.execute(
        """
        SELECT * FROM pending_confirmations
        WHERE status = 'pending' AND expires_at >= ?
        ORDER BY created_at DESC LIMIT 1
        """,
        (now,),
      ).fetchone()
      return self._confirm_row(row) if row else None

  def update_confirmation_status(self, action_id: str, status: str) -> dict[str, Any] | None:
    if status not in {"pending", "confirmed", "cancelled", "expired", "executed"}:
      raise ValueError(f"Invalid confirmation status: {status}")
    with self._lock, self._connect() as conn:
      conn.execute(
        "UPDATE pending_confirmations SET status = ? WHERE action_id = ?",
        (status, action_id),
      )
      row = conn.execute(
        "SELECT * FROM pending_confirmations WHERE action_id = ?", (action_id,)
      ).fetchone()
      return self._confirm_row(row) if row else None

  def claim_confirmation(self, action_id: str, status: str) -> dict[str, Any] | None:
    """Atomically transition a pending confirmation to status; return None if not pending."""
    if status not in {"confirmed", "cancelled", "expired", "executed"}:
      raise ValueError(f"Invalid confirmation status: {status}")
    with self._lock, self._connect() as conn:
      cur = conn.execute(
        "UPDATE pending_confirmations SET status = ? WHERE action_id = ? AND status = 'pending'",
        (status, action_id),
      )
      if not cur.rowcount:
        return None
      row = conn.execute(
        "SELECT * FROM pending_confirmations WHERE action_id = ?", (action_id,)
      ).fetchone()
      return self._confirm_row(row) if row else None

  @staticmethod
  def _confirm_row(row: sqlite3.Row) -> dict[str, Any]:
    return {
      "action_id": str(row["action_id"]),
      "task_name": str(row["task_name"]),
      "action": _safe_json_obj(row["action_json"]),
      "prompt_text": str(row["prompt_text"]),
      "mode": str(row["mode"]),
      "status": str(row["status"]),
      "expires_at": float(row["expires_at"]),
      "created_at": str(row["created_at"]),
    }

  # --- Flight recorder (rolling 24h) ---

  def record_flight(
    self,
    *,
    capture_id: str = "",
    transcript: str = "",
    phone_state: dict[str, Any] | None = None,
    lane: str = "",
    actions: list[dict[str, Any]] | None = None,
    stt_ms: float = 0.0,
    router_ms: float = 0.0,
    tts_first_ms: float = 0.0,
    total_ms: float = 0.0,
    audio_path: str = "",
    error: str = "",
    retention_sec: float = 24 * 3600.0,
  ) -> dict[str, Any]:
    now = time.time()
    cutoff = now - max(60.0, retention_sec)
    with self._lock, self._connect() as conn:
      cur = conn.execute(
        """
        INSERT INTO flight_recorder
          (capture_id, transcript, phone_state_json, lane, actions_json,
           stt_ms, router_ms, tts_first_ms, total_ms, audio_path, error, created_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
          capture_id,
          transcript,
          json.dumps(phone_state or {}, ensure_ascii=False, separators=(",", ":")),
          lane,
          json.dumps(actions or [], ensure_ascii=False, separators=(",", ":")),
          round(float(stt_ms), 2),
          round(float(router_ms), 2),
          round(float(tts_first_ms), 2),
          round(float(total_ms), 2),
          audio_path,
          error,
          now,
        ),
      )
      conn.execute("DELETE FROM flight_recorder WHERE created_at < ?", (cutoff,))
      row = conn.execute(
        "SELECT * FROM flight_recorder WHERE id = ?", (int(cur.lastrowid or 0),)
      ).fetchone()
      return self._flight_row(row)

  def list_flight_records(self, *, limit: int = 50) -> list[dict[str, Any]]:
    with self._lock, self._connect() as conn:
      rows = conn.execute(
        "SELECT * FROM flight_recorder ORDER BY id DESC LIMIT ?", (limit,)
      ).fetchall()
      return [self._flight_row(r) for r in rows]

  @staticmethod
  def _flight_row(row: sqlite3.Row) -> dict[str, Any]:
    return {
      "id": int(row["id"]),
      "capture_id": str(row["capture_id"]),
      "transcript": str(row["transcript"]),
      "phone_state": _safe_json_obj(row["phone_state_json"]),
      "lane": str(row["lane"]),
      "actions": _safe_json_list(row["actions_json"]),
      "stt_ms": float(row["stt_ms"]),
      "router_ms": float(row["router_ms"]),
      "tts_first_ms": float(row["tts_first_ms"]),
      "total_ms": float(row["total_ms"]),
      "audio_path": str(row["audio_path"]),
      "error": str(row["error"]),
      "created_at": float(row["created_at"]),
    }


def _safe_json_obj(raw: Any) -> dict[str, Any]:
  try:
    val = json.loads(str(raw or "{}"))
    return val if isinstance(val, dict) else {}
  except Exception:
    return {}


def _safe_json_list(raw: Any) -> list[Any]:
  try:
    val = json.loads(str(raw or "[]"))
    return val if isinstance(val, list) else []
  except Exception:
    return []

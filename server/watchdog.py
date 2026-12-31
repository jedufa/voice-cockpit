"""Deterministic non-AI Watchdog + Spoken Summarizer for background workers."""

from __future__ import annotations

import asyncio
import logging
import re
import time
from pathlib import Path
from typing import Any, Awaitable, Callable

from .config import Settings
from .state import VoiceStateStore
from .topic_titles import titled_reply
from .tts import StreamingTtsEngine, clean_text_for_speech

log = logging.getLogger(__name__)


def build_headline(task_name: str, status: str) -> str:
  short_name = " ".join(str(task_name or "Task").split())[:80]
  if status == "needs_input":
    return f"{short_name} needs your answer."
  if status == "failed":
    return f"{short_name} hit an error."
  if status == "cancelled":
    return f"{short_name} was cancelled."
  return f"{short_name} ready. Read it?"


def summarize_for_speech(
  task_name: str, output_text: str, status: str, error: str = "", *, include_task_name: bool = True
) -> str:
  """Deterministic spoken briefing generator (30-60s cap, clean natural sentences)."""
  if status == "needs_input":
    cleaned = clean_text_for_speech(output_text)[-260:]
    return f"{task_name} is asking: {cleaned or 'Should I proceed? Yes or no?'}"
  if status == "failed":
    detail = clean_text_for_speech(error or output_text)[:220]
    return f"{task_name} failed. {detail or 'Check the logs for details.'}"
  if status == "cancelled":
    return f"{task_name} was cancelled."

  cleaned = clean_text_for_speech(output_text)
  if not cleaned:
    return f"{task_name} finished with no extra output."
  # Keep concise ~90 words max for pleasant listening.
  words = cleaned.split()
  if len(words) > 95:
    cleaned = " ".join(words[:95]).rstrip(" ,;") + ". Full details are saved on the server."
  # Prefix task name cleanly if not already mentioned.
  if include_task_name and task_name.lower() not in cleaned[:60].lower():
    return f"{task_name} is done. {cleaned}"
  return cleaned


class DeterministicWatchdog:
  """Pure Python watchdog monitoring worker progress, stalls, rate limits, and completion briefings."""

  def __init__(
    self,
    *,
    settings: Settings,
    store: VoiceStateStore,
    tts: StreamingTtsEngine,
    on_inbox_ready: Callable[[dict[str, Any], bool], Awaitable[None]] | None = None,
    on_alert: Callable[[dict[str, Any]], Awaitable[None]] | None = None,
  ) -> None:
    self.settings = settings
    self.store = store
    self.tts = tts
    self._on_inbox_ready = on_inbox_ready
    self._on_alert = on_alert
    self._loop: asyncio.AbstractEventLoop | None = None
    self._task: asyncio.Task[None] | None = None
    self._stop_event = asyncio.Event()

  def start(self, loop: asyncio.AbstractEventLoop) -> None:
    self._loop = loop
    self._stop_event.clear()
    self._task = loop.create_task(self._poll_loop(), name="voice-cockpit-watchdog")

  async def stop(self) -> None:
    self._stop_event.set()
    if self._task is not None:
      try:
        await asyncio.wait_for(self._task, timeout=3.0)
      except Exception:
        self._task.cancel()
      self._task = None

  def handle_job_finished_sync(self, job: dict[str, Any], status: str) -> dict[str, Any]:
    """Create inbox item, pre-render briefing audio WAV, and notify connected phones."""
    task_name = str(job.get("task_name") or "Background task")
    full_text = str(job.get("output_text") or job.get("error") or "")
    error = str(job.get("error") or "")
    answer_ready = bool(job.get("answer_only")) and status == "complete"
    headline = build_headline(task_name, status)
    briefing_text = summarize_for_speech(task_name, full_text, status, error=error, include_task_name=not answer_ready)
    if answer_ready:
      briefing_text = titled_reply(task_name, briefing_text)
    priority = "high" if status in {"failed", "needs_input"} else "normal"

    item = self.store.create_inbox_item(
      job_id=str(job.get("job_id") or ""),
      task_name=task_name,
      headline=headline,
      briefing_text=briefing_text,
      full_text=full_text or briefing_text,
      priority=priority,
      conversation_id=str(job.get("conversation_id") or ""),
    )

    audio_file = self.settings.audio_cache_dir / f"inbox_{item['id']}.wav"
    try:
      self.tts.render_to_wav(briefing_text, audio_file)
      item["audio_path"] = str(audio_file)
      # Update audio_path in DB.
      with self.store._lock, self.store._connect() as conn:  # noqa: SLF001
        conn.execute("UPDATE inbox_items SET audio_path = ? WHERE id = ?", (str(audio_file), item["id"]))
    except Exception as exc:
      log.warning("Could not pre-render briefing WAV for inbox #%d: %s", item["id"], exc)

    if self._loop is not None and self._on_inbox_ready is not None:
      is_alert = priority == "high"
      asyncio.run_coroutine_threadsafe(self._on_inbox_ready(item, is_alert), self._loop)
    return item

  def check_stalls_once(self, *, now: float | None = None) -> list[dict[str, Any]]:
    """Deterministic stall detector: flags running jobs silent past worker_stall_sec."""
    current = time.time() if now is None else now
    alerts: list[dict[str, Any]] = []
    running = self.store.list_jobs(status="running", limit=100)
    for job in running:
      if int(job.get("alerted_stall") or 0):
        continue
      last_prog = float(job.get("last_progress_at") or current)
      silent_for = current - last_prog
      if silent_for >= self.settings.worker_stall_sec:
        jid = str(job["job_id"])
        task_name = str(job.get("task_name") or "Background task")
        self.store.update_job(jid, alerted_stall=True, touch_progress=False)
        alert = {
          "type": "agent_alert",
          "job_id": jid,
          "task_name": task_name,
          "severity": "warning",
          "message": f"{task_name} has been silent for {int(silent_for)} seconds. Check status or cancel?",
        }
        alerts.append(alert)
        if self._loop is not None and self._on_alert is not None:
          try:
            running_loop = asyncio.get_running_loop()
            if running_loop is self._loop:
              self._loop.create_task(self._on_alert(alert))
            else:
              asyncio.run_coroutine_threadsafe(self._on_alert(alert), self._loop)
          except RuntimeError:
            asyncio.run_coroutine_threadsafe(self._on_alert(alert), self._loop)
    return alerts

  async def _poll_loop(self) -> None:
    while not self._stop_event.is_set():
      try:
        self.check_stalls_once()
      except Exception:
        log.exception("Watchdog poll failed")
      try:
        await asyncio.wait_for(self._stop_event.wait(), timeout=self.settings.watchdog_interval_sec)
      except asyncio.TimeoutError:
        continue

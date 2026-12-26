"""Tests for SQLite state store, capture_id idempotency, and two-layer Correction Log."""

from __future__ import annotations

from pathlib import Path

from server.correction_log import CorrectionLog, extract_rule_from_utterance
from server.state import VoiceStateStore


def test_capture_idempotency(tmp_path: Path) -> None:
  store = VoiceStateStore(tmp_path / "test.sqlite3")
  is_new, row = store.register_capture("cap_123", source="live", phone_state={"mode": "idle"})
  assert is_new is True
  assert row["capture_id"] == "cap_123"

  store.complete_capture("cap_123", transcript="hello", decision={"lane": "laneB"}, status="complete")

  is_new2, row2 = store.register_capture("cap_123", source="offline", phone_state={"mode": "idle"})
  assert is_new2 is False
  assert row2["status"] == "complete"
  assert row2["decision"]["lane"] == "laneB"


def test_orphan_recovery_and_flight_recorder(tmp_path: Path) -> None:
  store = VoiceStateStore(tmp_path / "test.sqlite3")
  store.create_job(job_id="j1", task_name="Build app", prompt="build", status="running")
  recovered = store.recover_orphaned_jobs()
  assert recovered == 1
  job = store.get_job("j1")
  assert job is not None and job["status"] == "failed"

  store.record_flight(capture_id="c1", transcript="server status", lane="laneB", stt_ms=120, router_ms=3, total_ms=250)
  rows = store.list_flight_records(limit=10)
  assert len(rows) == 1
  assert rows[0]["transcript"] == "server status"
  assert rows[0]["router_ms"] == 3.0


def test_correction_log_vocab_and_retrieval(tmp_path: Path) -> None:
  fake_home = tmp_path / "home"
  (fake_home / "alpha-project" / ".git").mkdir(parents=True)
  (fake_home / "beta-service" / ".git").mkdir(parents=True)

  cl = CorrectionLog(
    vocab_path=tmp_path / "vocab.txt",
    rules_path=tmp_path / "rules.md",
    history_path=tmp_path / "history.jsonl",
    scan_root=fake_home,
  )
  vocab = cl.list_vocab()
  assert "alpha-project" in vocab
  assert "beta-service" in vocab

  added = cl.add_vocab_terms(["Kubernetes", "kubernetes", "ExampleProject"])
  assert added == ["Kubernetes", "ExampleProject"]

  entry = cl.record_correction(utterance="No, you got that wrong—next time always check beta-service logs first")
  assert "beta-service logs first" in entry["extracted_rule"].lower()

  # Seed extra rules to exercise TF-IDF retrieval.
  for i in range(10):
    cl.append_rule(f"Generic formatting preference number {i} for daily email digests.")
  relevant = cl.retrieve_relevant_rules("check beta-service logs", {"mode": "idle"}, top_k=3)
  assert any("beta-service" in r.lower() for r in relevant)

  hw = tmp_path / "hotwords.txt"
  cl.generate_hotwords_file(hw)
  assert "KUBERNETES" in hw.read_text(encoding="utf-8")
  assert extract_rule_from_utterance("remember that deploy means staging").lower() == "deploy means staging."

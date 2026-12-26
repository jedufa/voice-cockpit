"""Two-layer Correction Log: vocab.txt (STT hotwords) + rules.md (Router behavior rules)."""

from __future__ import annotations

import json
import math
import re
import threading
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


TOKEN_RE = re.compile(r"[a-z0-9]{2,}")
STOP_WORDS = {
  "the", "and", "for", "that", "this", "with", "from", "have", "what", "when",
  "where", "which", "your", "about", "into", "next", "time", "always", "never",
  "please", "just", "make", "sure", "then", "than", "also", "want", "need",
  "say", "said", "got", "wrong", "instead", "not", "yes", "you", "are", "was",
  "were", "will", "would", "could", "should", "can", "did", "does", "done",
}

DEFAULT_RULES_HEADER = """# Voice Cockpit Correction Rules

Plain-English rules automatically injected into the Front-Desk AI context.
Edit freely — changes take effect on the very next voice command.
"""


def _utc_now() -> str:
  return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def _tokenize(text: str) -> list[str]:
  return [t for t in TOKEN_RE.findall(str(text or "").lower()) if t not in STOP_WORDS]


class CorrectionLog:
  """Manages vocab.txt, rules.md, and corrections_history.jsonl."""

  def __init__(
    self,
    *,
    vocab_path: Path,
    rules_path: Path,
    history_path: Path,
    scan_root: Path | None = None,
  ) -> None:
    self.vocab_path = Path(vocab_path)
    self.rules_path = Path(rules_path)
    self.history_path = Path(history_path)
    self.scan_root = scan_root
    self._lock = threading.RLock()
    self._ensure_files()

  def _ensure_files(self) -> None:
    self.vocab_path.parent.mkdir(parents=True, exist_ok=True)
    self.rules_path.parent.mkdir(parents=True, exist_ok=True)
    self.history_path.parent.mkdir(parents=True, exist_ok=True)

    if not self.vocab_path.exists():
      seeded = self._discover_default_vocab()
      self.vocab_path.write_text("\n".join(seeded) + ("\n" if seeded else ""), encoding="utf-8")

    if not self.rules_path.exists():
      default_rules = (
        DEFAULT_RULES_HEADER
        + "\n- Keep spoken replies concise and natural for headphones; never read raw code blocks.\n"
        + "- When the user says 'my coding agent' without naming a repo, use the last active repo or agy-mobile.\n"
      )
      self.rules_path.write_text(default_rules, encoding="utf-8")

    if not self.history_path.exists():
      self.history_path.write_text("", encoding="utf-8")

  def _discover_default_vocab(self) -> list[str]:
    terms: list[str] = ["AGY", "Codex", "Tailscale", "Zipformer", "Piper", "voice cockpit"]
    seen = {t.lower() for t in terms}
    if self.scan_root and self.scan_root.is_dir():
      try:
        for child in sorted(self.scan_root.iterdir()):
          if not child.is_dir() or child.name.startswith("."):
            continue
          if (child / ".git").exists():
            clean = child.name.strip()
            if clean and clean.lower() not in seen:
              terms.append(clean)
              seen.add(clean.lower())
      except OSError:
        pass
    return terms[:120]

  def list_vocab(self) -> list[str]:
    with self._lock:
      if not self.vocab_path.exists():
        return []
      lines = [ln.strip() for ln in self.vocab_path.read_text(encoding="utf-8").splitlines()]
      return [ln for ln in lines if ln and not ln.startswith("#")]

  def add_vocab_terms(self, terms: list[str]) -> list[str]:
    with self._lock:
      existing = self.list_vocab()
      seen = {t.lower() for t in existing}
      added: list[str] = []
      for raw in terms:
        clean = " ".join(str(raw or "").strip().split())
        if clean and clean.lower() not in seen:
          existing.append(clean)
          seen.add(clean.lower())
          added.append(clean)
      if added:
        self.vocab_path.write_text("\n".join(existing) + "\n", encoding="utf-8")
      return added

  def set_vocab_text(self, text: str) -> list[str]:
    with self._lock:
      lines = [" ".join(ln.strip().split()) for ln in str(text or "").splitlines()]
      deduped: list[str] = []
      seen: set[str] = set()
      for ln in lines:
        if ln and not ln.startswith("#") and ln.lower() not in seen:
          deduped.append(ln)
          seen.add(ln.lower())
      self.vocab_path.write_text("\n".join(deduped) + ("\n" if deduped else ""), encoding="utf-8")
      return deduped

  def get_rules_markdown(self) -> str:
    with self._lock:
      if not self.rules_path.exists():
        return DEFAULT_RULES_HEADER
      return self.rules_path.read_text(encoding="utf-8")

  def save_rules_markdown(self, markdown: str) -> list[str]:
    with self._lock:
      content = str(markdown or "").rstrip() + "\n"
      self.rules_path.write_text(content, encoding="utf-8")
      return self.list_rules()

  def list_rules(self) -> list[str]:
    with self._lock:
      md = self.get_rules_markdown()
      rules: list[str] = []
      for line in md.splitlines():
        s = line.strip()
        if s.startswith(("- ", "* ")):
          body = s[2:].strip()
          if body:
            rules.append(body)
      return rules

  def append_rule(self, rule: str) -> bool:
    clean = " ".join(str(rule or "").strip().split())
    if not clean:
      return False
    with self._lock:
      existing = self.list_rules()
      if any(r.lower() == clean.lower() for r in existing):
        return False
      md = self.get_rules_markdown().rstrip()
      self.rules_path.write_text(f"{md}\n- {clean}\n", encoding="utf-8")
      return True

  def record_correction(
    self,
    *,
    utterance: str,
    prior_turn: dict[str, Any] | None = None,
    extracted_rule: str = "",
    vocab_terms: list[str] | None = None,
  ) -> dict[str, Any]:
    rule = " ".join(str(extracted_rule or "").strip().split())
    if not rule:
      rule = extract_rule_from_utterance(utterance)
    vocab_added = self.add_vocab_terms(vocab_terms or [])
    rule_added = self.append_rule(rule) if rule else False

    entry = {
      "timestamp": _utc_now(),
      "utterance": str(utterance or "").strip(),
      "prior_turn": prior_turn or {},
      "extracted_rule": rule,
      "rule_added": rule_added,
      "vocab_added": vocab_added,
    }
    with self._lock:
      with self.history_path.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(entry, ensure_ascii=False) + "\n")
    return entry

  def list_history(self, limit: int = 30) -> list[dict[str, Any]]:
    with self._lock:
      if not self.history_path.exists():
        return []
      rows: list[dict[str, Any]] = []
      for line in self.history_path.read_text(encoding="utf-8").splitlines():
        raw = line.strip()
        if not raw:
          continue
        try:
          obj = json.loads(raw)
          if isinstance(obj, dict):
            rows.append(obj)
        except Exception:
          continue
      return list(reversed(rows[-limit:]))

  def retrieve_relevant_rules(
    self,
    transcript: str,
    phone_state: dict[str, Any] | None = None,
    *,
    top_k: int = 8,
  ) -> list[str]:
    """Lightweight token/IDF overlap retrieval over rules.md (zero external ML deps)."""
    rules = self.list_rules()
    if len(rules) <= top_k:
      return rules

    query_text = f"{transcript} {(phone_state or {}).get('mode', '')} {(phone_state or {}).get('current_task', '')}"
    query_tokens = set(_tokenize(query_text))
    doc_tokens = [_tokenize(r) for r in rules]

    n_docs = len(rules)
    df: Counter[str] = Counter()
    for toks in doc_tokens:
      for t in set(toks):
        df[t] += 1

    scored: list[tuple[float, int, str]] = []
    for idx, (rule, toks) in enumerate(zip(rules, doc_tokens)):
      score = 0.0
      tf = Counter(toks)
      for q in query_tokens:
        if q in tf:
          idf = math.log((n_docs + 1) / (df[q] + 1)) + 1.0
          score += tf[q] * idf
      # Slight recency boost so newly spoken rules surface immediately.
      recency_boost = 0.15 * (idx / max(1, n_docs - 1))
      scored.append((score + recency_boost, idx, rule))

    scored.sort(key=lambda item: (item[0], item[1]), reverse=True)
    return [rule for _, _, rule in scored[:top_k]]

  def generate_hotwords_file(self, out_path: Path) -> Path | None:
    terms = self.list_vocab()
    if not terms:
      return None
    out_path.parent.mkdir(parents=True, exist_ok=True)
    # Clean hyphen/underscore-separated repo names (e.g. sample-project -> SAMPLE PROJECT)
    # so sherpa-onnx BPE hotword encoding never chokes on missing punctuation tokens.
    seen: set[str] = set()
    clean_lines: list[str] = []
    for t in terms:
      cleaned = re.sub(r"[-_./]+", " ", str(t or "")).strip()
      cleaned = re.sub(r"\s+", " ", cleaned).upper()
      if cleaned and re.search(r"[A-Z0-9]", cleaned) and cleaned not in seen:
        seen.add(cleaned)
        clean_lines.append(cleaned)
    out_path.write_text("\n".join(clean_lines) + "\n", encoding="utf-8")
    return out_path

  def snapshot(self) -> dict[str, Any]:
    return {
      "vocab": self.list_vocab(),
      "vocab_text": "\n".join(self.list_vocab()),
      "rules": self.list_rules(),
      "rules_markdown": self.get_rules_markdown(),
      "history": self.list_history(limit=25),
    }


def extract_rule_from_utterance(utterance: str) -> str:
  text = " ".join(str(utterance or "").strip().split())
  if not text:
    return ""
  patterns = [
    r"(?:no,?\s*)?(?:you got that wrong[\s,—:-]*)?next time\s+(?:always\s+)?(.+)",
    r"remember\s+(?:that\s+)?(.+)",
    r"from now on,?\s*(.+)",
    r"always\s+(.+)",
    r"never\s+(.+)",
  ]
  for pat in patterns:
    m = re.search(pat, text, flags=re.IGNORECASE)
    if m:
      tail = m.group(1).strip(" .")
      if pat.startswith("always"):
        return f"Always {tail}."
      if pat.startswith("never"):
        return f"Never {tail}."
      return tail[0].upper() + tail[1:] + ("." if not tail.endswith(".") else "")
  return text[0].upper() + text[1:] + ("." if not text.endswith(".") else "")

"""Shared bounds for AI-generated topic labels used on screen and in speech."""

from __future__ import annotations

import re


def clean_topic_title(value: object) -> str:
  if not isinstance(value, str):
    return ""
  title = re.sub(r"\s+", " ", value).strip(" \"'`#*:.-")
  return " ".join(title.split()[:6])[:80].rstrip()


def titled_reply(title: str, response: str) -> str:
  return f"{title}: {response}" if title else response


def topic_output_prompt(prompt: str) -> str:
  return (
    f"{prompt}\n\nVoice Cockpit response format: Start your final response with exactly one "
    "line 'Topic: <concise descriptive title>'. Determine the title from this submitted request, "
    "in its language, using 2-6 words (maximum 80 characters). Then give your response on the "
    "following lines. If the request covers several topics, label each answer section clearly."
  )


def extract_topic_output(output: str) -> tuple[str, str]:
  # A provider fallback notice may precede the model's final response.
  match = re.search(r"^Topic:[ \t]*([^\n]+)\n", output, re.MULTILINE)
  if match is None or not output[match.end():].strip():
    return "", output
  title = clean_topic_title(match.group(1))
  if not title:
    return "", output
  return title, (output[:match.start()] + output[match.end():]).strip()

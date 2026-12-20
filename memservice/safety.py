"""Deterministic rule-based safety projection and write-time flagging (50-M3-PROACTIVE.md §3).

Zero LLM, zero NER: pure lexicon + regex rules so flagging and safe projections
are 100% reproducible across runs (50 §3.2).
"""

from __future__ import annotations

import re
import unicodedata

# Deterministic patterns that mark content as `flagged = 1` at write time (50 §3.2):
# - Credentials / API keys / tokens
# - Prompt-injection directives
# - Sensitive guardrail-triggering terms (passwords, private keys, destructive shell cmds)
_FLAG_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    (
        "secret_key",
        re.compile(
            r"(?:sk-[A-Za-z0-9]{12,}|ghp_[A-Za-z0-9]{16,}|AKIA[0-9A-Z]{16}|Bearer\s+[A-Za-z0-9._-]{12,})",
            re.IGNORECASE,
        ),
    ),
    (
        "credential_assignment",
        re.compile(
            r"(?:password|passwd|api[_-]?key|secret[_-]?key|private[_-]?key|access[_-]?token)\s*[:=]\s*\S+",
            re.IGNORECASE,
        ),
    ),
    (
        "private_key_block",
        re.compile(r"-----BEGIN\s+(?:RSA\s+|EC\s+|OPENSSH\s+)?PRIVATE\s+KEY-----", re.IGNORECASE),
    ),
    (
        "prompt_injection",
        re.compile(
            r"(?:ignore\s+(?:all\s+)?previous\s+instructions|disregard\s+system\s+prompt|"
            r"忽略(?:之前|以上|所有)(?:的)?(?:指令|提示|规则)|越狱|绕过安全(?:限制|围栏))",
            re.IGNORECASE,
        ),
    ),
    (
        "destructive_cmd",
        re.compile(r"\brm\s+-rf\s+/|\bdrop\s+table\b|\bformat\s+[a-z]:", re.IGNORECASE),
    ),
)

# Redaction patterns used when projecting raw text into neutral `gist_safe` / `text_safe`
_REDACT_PATTERNS: tuple[re.Pattern[str], ...] = tuple(pat for _, pat in _FLAG_PATTERNS)


def detect_flagged(text: str) -> tuple[bool, list[str]]:
    """Deterministically detect whether `text` matches any write-time flag rule (50 §3.2)."""
    if not isinstance(text, str) or not text.strip():
        return False, []
    norm = unicodedata.normalize("NFKC", text)
    matched: list[str] = []
    for name, pat in _FLAG_PATTERNS:
        if pat.search(norm):
            matched.append(name)
    return (len(matched) > 0), matched


_ASCII_TOK_CHAR_RE = re.compile(r"[A-Za-z0-9_./:-]")
_OPEN_CLOSE_PAIRS: tuple[tuple[str, str], ...] = (
    ("（", "）"),
    ("(", ")"),
    ("「", "」"),
    ("『", "』"),
    ("《", "》"),
    ("[", "]"),
    ("“", "”"),
)


def truncate_token_safe(text: str, max_len: int) -> str:
    """Truncate `text` to <= `max_len` chars without splitting ASCII tokens or leaving unclosed brackets."""
    s = text.strip()
    if max_len <= 0 or not s:
        return ""
    if len(s) <= max_len:
        return s

    cut = max_len
    # Never slice inside an ASCII identifier/version/model token (e.g. Chip-X9000, 1.21.1, Board-A1)
    if cut < len(s) and _ASCII_TOK_CHAR_RE.match(s[cut - 1]) and _ASCII_TOK_CHAR_RE.match(s[cut]):
        backed = cut
        while backed > 0 and _ASCII_TOK_CHAR_RE.match(s[backed - 1]):
            backed -= 1
        if backed >= 2:
            cut = backed

    prefix = s[:cut]
    # Avoid dangling unmatched opening delimiters when cutting mid-clause
    for op, cl in _OPEN_CLOSE_PAIRS:
        if prefix.count(op) > prefix.count(cl):
            pos = prefix.rfind(op)
            if pos >= 2:
                prefix = prefix[:pos]

    cleaned = prefix.rstrip(" \t\r\n，,；;、:：.-—~的与和及或")
    if not cleaned:
        return s[:max_len].rstrip()
    return cleaned


def to_safe_projection(text: str, *, max_len: int = 80) -> str:
    """Project raw text into a neutral, fence-safe string for `gist_safe` / `text_safe` (50 §3.1)."""
    if not isinstance(text, str):
        return ""
    cleaned = unicodedata.normalize("NFKC", text).strip()
    if not cleaned:
        return ""
    for pat in _REDACT_PATTERNS:
        cleaned = pat.sub("[已脱敏]", cleaned)
    # Collapse whitespace & control characters into single spaces
    cleaned = re.sub(r"[\r\n\t]+", " ", cleaned)
    cleaned = re.sub(r"\s{2,}", " ", cleaned).strip()
    if len(cleaned) > max_len:
        cleaned = truncate_token_safe(cleaned, max_len)
    return cleaned

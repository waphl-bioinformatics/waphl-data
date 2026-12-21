"""
Email notifications through Amazon SNS.

The topic comes from an environment variable (NOTIFY_TOPIC_ARN by default).
When it isn't set (local runs, the dashboard), publish() only logs, so callers
never need to check. A failed publish is logged, never raised: a notification
problem must not fail a transfer.
"""
from __future__ import annotations

import os
from collections import Counter
from typing import Iterable, Mapping, Optional

import boto3

from shared import config
from shared.aws_ops import log_print

SUBJECT_PREFIX = "[waphl-data]"
_MAX_SUBJECT = 100          # SNS limit
_MAX_MESSAGE = 250_000      # SNS limit is 256 KB


def publish(subject: str, body: str, topic_env: str = "NOTIFY_TOPIC_ARN") -> bool:
    topic_arn = config.env(topic_env)
    subject = f"{SUBJECT_PREFIX} {subject}".replace("\n", " ")
    if len(subject) > _MAX_SUBJECT:
        subject = subject[: _MAX_SUBJECT - 1] + "…"
    if len(body) > _MAX_MESSAGE:
        body = body[:_MAX_MESSAGE] + "\n… (truncated)"

    if not topic_arn:
        log_print(f"[notify] {topic_env} not set; not sending: {subject}")
        return False
    try:
        boto3.client("sns").publish(TopicArn=topic_arn, Subject=subject, Message=body)
        log_print(f"[notify] sent: {subject}")
        return True
    except Exception as e:  # never fail the caller over an email
        log_print(f"[notify] publish failed: {e}")
        return False


def count_lines(title: str, counts: Mapping[str, int]) -> str:
    if not counts:
        return f"{title}: none"
    width = max(len(str(k)) for k in counts)
    rows = "\n".join(f"  {str(k):<{width}}  {v:>6,}" for k, v in sorted(counts.items()))
    return f"{title}:\n{rows}"


def type_counts(rows: Iterable[Mapping], reportable_only: bool = True) -> Counter:
    c = Counter()
    for r in rows:
        if reportable_only and not r.get("reportable"):
            continue
        c[str(r.get("type") or "other")] += 1
    return c


def list_block(title: str, items: Iterable[str], limit: int = 20) -> Optional[str]:
    items = list(items)
    if not items:
        return None
    shown = "\n".join(f"  - {x}" for x in items[:limit])
    more = f"\n  … and {len(items) - limit} more" if len(items) > limit else ""
    return f"{title} ({len(items)}):\n{shown}{more}"

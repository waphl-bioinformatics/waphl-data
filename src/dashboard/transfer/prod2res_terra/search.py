"""
Search a Terra workspace's submissions directly (not the cache).

The run cache only holds what the Terra gather job chose to track: the newest
finished submission per entity type. This lists every submission in the
workspace from the Terra API and says, for each one missing from the cache,
why the gather job left it out -- using the same rules as
prod2res_terra.gather (kept here without importing it, so this module has no
AWS clients or Terra calls at import time).
"""
from __future__ import annotations

import re
from datetime import timezone
from typing import Iterable, List, Optional

import pandas as pd
from dateutil import parser

UUID_RX = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", re.IGNORECASE)

COLUMNS = ["submitted", "workflow_name", "entity_type", "entity_name", "status", "workflows",
           "transfer_status", "note", "submitter", "submission_id", "submission_time"]


def parse(sub: dict) -> dict:
    """The fields the gather job uses (same parsing), plus a few for display."""
    entity = sub.get("submissionEntity") or {}
    ts = int(parser.isoparse(sub["submissionDate"]).replace(tzinfo=timezone.utc).timestamp())
    wf = sub.get("workflowStatuses") or {}
    return {
        "entity_type": re.sub("_set$", "", entity.get("entityType", "") or ""),
        "entity_name": entity.get("entityName", "") or "",
        "workflow_name": sub.get("methodConfigurationName", "") or "",
        "submission_id": sub["submissionId"],
        "submission_time": ts,
        "submitted": pd.Timestamp(ts, unit="s", tz="UTC").strftime("%Y-%m-%d %H:%M UTC"),
        "status": sub.get("status", "") or "",
        "workflow_statuses": wf,
        "workflows": ", ".join(f"{k} {v}" for k, v in sorted(wf.items())),
        "submitter": sub.get("submitter", "") or "",
    }


def _excluded(name: str, patterns: Iterable[str]) -> Optional[str]:
    for p in patterns or []:
        if re.search(p, name, flags=re.IGNORECASE):
            return p
    return None


def annotate(submissions: List[dict], entity_types: Iterable[str], cache: Optional[pd.DataFrame],
             exclude_patterns: Iterable[str] = ()) -> pd.DataFrame:
    """One row per submission, newest first, with its cache status and, when it
    isn't in the cache, why."""
    entity_types = set(entity_types or [])
    rows, skipped = [], 0
    for s in submissions or []:
        try:
            rows.append(parse(s))
        except Exception:
            skipped += 1
    if not rows:
        return pd.DataFrame(columns=COLUMNS)

    cached = {}
    if cache is not None and not cache.empty and "submission_id" in cache.columns:
        status = cache["transfer_status"] if "transfer_status" in cache.columns else ""
        cached = dict(zip(cache["submission_id"].astype(str), pd.Series(status, index=cache.index).astype(str)))

    # The gather job's rules, in its order.
    for r in rows:
        r["_excluded"] = _excluded(r["workflow_name"], exclude_patterns)
        r["_eligible"] = (not r["_excluded"] and r["entity_type"] in entity_types and r["status"] == "Done"
                          and "Succeeded" in r["workflow_statuses"])
    newest = {}
    for r in rows:
        if r["_eligible"]:
            cur = newest.get(r["entity_type"])
            if cur is None or r["submission_time"] > cur["submission_time"]:
                newest[r["entity_type"]] = r

    for r in rows:
        sid = r["submission_id"]
        r["transfer_status"] = cached.get(sid, "")
        if sid in cached:
            r["note"] = "In the cache"
        elif r["_excluded"]:
            r["note"] = f"Workflow name matches an excluded pattern ({r['_excluded']})"
        elif r["status"] != "Done":
            r["note"] = f"Submission is {r['status'] or 'not done'}"
        elif "Succeeded" not in r["workflow_statuses"]:
            r["note"] = "No workflow succeeded"
        elif r["entity_type"] not in entity_types:
            r["note"] = f"Entity table '{r['entity_type']}' no longer exists in the workspace"
        elif newest.get(r["entity_type"]) is not r:
            n = newest[r["entity_type"]]
            r["note"] = (f"A newer submission on '{r['entity_type']}' is the one tracked "
                         f"({n['workflow_name']}, {n['submitted']})")
        else:
            r["note"] = "Newest for its entity: not picked up yet (Refresh workspace cache)"

    df = pd.DataFrame(rows)[COLUMNS]
    return df.sort_values("submission_time", ascending=False, kind="stable").reset_index(drop=True)


def filter_rows(df: pd.DataFrame, query: str, missing_only: bool = False) -> pd.DataFrame:
    """Rows matching every word of `query` (case-insensitive) in the workflow,
    entity, submission id, date or submitter. A pasted Terra link is reduced to
    its submission id."""
    out = df
    if missing_only and not out.empty:
        out = out[out["transfer_status"] == ""]
    q = (query or "").strip()
    if not q or out.empty:
        return out
    m = UUID_RX.search(q)
    words = [m.group(0).lower()] if m else q.lower().split()
    hay = out[["workflow_name", "entity_type", "entity_name", "submission_id", "submitted", "submitter"]] \
        .astype(str).agg(" ".join, axis=1).str.lower()
    keep = pd.Series(True, index=out.index)
    for w in words:
        keep &= hay.str.contains(w, regex=False)
    return out[keep]


def fetch(project: str, workspace: str):
    """(submissions, entity type names) from the Terra API. Needs firecloud and
    Google credentials (set up by the caller)."""
    from firecloud import api as fapi
    subs = fapi.list_submissions(project, workspace)
    if subs.status_code != 200:
        raise RuntimeError(f"Terra didn't list submissions for {workspace} ({subs.status_code}): {subs.text[:300]}")
    ents = fapi.list_entity_types(project, workspace)
    if ents.status_code != 200:
        raise RuntimeError(f"Terra didn't list entity types for {workspace} ({ents.status_code}): {ents.text[:300]}")
    return subs.json(), list(ents.json() or {})

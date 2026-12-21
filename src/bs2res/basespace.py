"""
Minimal BaseSpace Sequence Hub API client for bs2res.

Each BaseSpace environment (main, an enterprise domain, a regional instance)
has its own API server and access token. They are read from the BaseSpace
secret the stack creates (BASESPACE_SECRET_ARN), or from BASESPACE_ENVIRONMENTS
for local runs, as JSON (see shared.config):

    {"environments": [
        {"name": "main", "api_server": "https://api.basespace.illumina.com",
         "access_token": "..."},
        {"name": "euc1", "api_server": "https://api.euc1.sh.basespace.illumina.com",
         "access_token": "..."}
    ]}

Endpoints used (token in the `x-access-token` header):
    GET v1pre3/users/current/runs   list runs (newest first)
    GET v1pre3/runs/{id}            run details
    GET v2/runs/{id}/files          run files (sample sheet, RunInfo.xml, ...)
    GET v2/datasets?inputruns={id}  FASTQ datasets made from a run
    GET v2/datasets/{id}/files      the FASTQ files of a dataset

A FASTQ generation is one app session: the original FASTQ generation and each
requeue create datasets under their own app session, so the newest complete
app session is the run's current set of FASTQs.
"""
from __future__ import annotations

import hashlib
import json
import re
import time
from datetime import datetime, timezone
from typing import Any, Dict, Iterable, Iterator, List, Optional, Tuple
from urllib.parse import urljoin, urlparse

import requests

from shared import config

RUN_FILE_EXTENSIONS = ".csv,.xml"
RUN_LEVEL_FILES = ("RunInfo.xml", "RunParameters.xml")
SAMPLESHEET_PREFIX = "samplesheet"
UNDETERMINED = "undetermined"
APPSESSION_DONE = {"", "complete", "completed", "succeeded"}
# A dataset holds up its generation only when its upload status says it's
# still being written or failed; any other value (Complete, Completed, ...) is done.
DATASET_NOT_DONE = {"pending", "queued", "running", "uploading", "inprogress", "in progress", "in_progress",
                    "aborted", "failed", "error", "timedout", "timed out"}
RETRY_STATUS = {429, 500, 502, 503, 504}


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
def load_environments(refresh: bool = False) -> List[Dict[str, str]]:
    """Environment list from the BaseSpace secret (or BASESPACE_ENVIRONMENTS locally)."""
    data = config.basespace_environments(refresh)
    envs = data.get("environments", data) if isinstance(data, dict) else data
    if not isinstance(envs, list) or not envs:
        raise config.ConfigError("The BaseSpace secret must hold {\"environments\": [...]} with at least one entry")
    out = []
    for e in envs:
        name, server, token = e.get("name"), e.get("api_server"), e.get("access_token")
        if not (name and server and token):
            raise config.ConfigError(f"BaseSpace environment entry needs name, api_server and access_token: {sorted(e)}")
        out.append({"name": str(name), "api_server": str(server).rstrip("/") + "/", "access_token": str(token)})
    names = [e["name"] for e in out]
    if len(set(names)) != len(names):
        raise config.ConfigError(f"Duplicate BaseSpace environment names: {names}")
    return out


def get_environment(name: str, envs: Optional[List[Dict[str, str]]] = None) -> Dict[str, str]:
    for e in envs or load_environments():
        if e["name"] == name:
            return e
    raise config.ConfigError(f"BaseSpace environment {name!r} is not configured")


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def to_epoch(value: Any) -> int:
    """ISO-8601 text (BaseSpace dates) -> epoch seconds; 0 when missing."""
    if not value:
        return 0
    if isinstance(value, (int, float)):
        return int(value)
    s = str(value).strip().replace("Z", "+00:00")
    # Fractions longer than 6 digits ("…:05.1234567Z") are cut to microseconds.
    s = re.sub(r"(\.\d{6})\d+", r"\1", s)
    dt = datetime.fromisoformat(s)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return int(dt.timestamp())


def run_name(run: Dict[str, Any]) -> str:
    return str(run.get("ExperimentName") or run.get("Name") or run.get("Id"))


def dataset_sample_name(ds: Dict[str, Any]) -> str:
    """The biosample a FASTQ dataset belongs to.

    Dataset objects don't carry the biosample directly; FASTQ datasets are
    named after it (sometimes with a lane suffix such as "_L1"). Some API
    responses include it in BioSample or Properties, which win when present.
    """
    bio = ds.get("BioSample") or {}
    if isinstance(bio, dict) and (bio.get("BioSampleName") or bio.get("Name")):
        return str(bio.get("BioSampleName") or bio.get("Name"))
    props = ds.get("Properties") or {}
    items = props.get("Items", []) if isinstance(props, dict) else props
    for p in items or []:
        if "biosample" in str(p.get("Name", "")).lower():
            for k in ("BioSample", "Content"):
                v = p.get(k)
                if isinstance(v, dict) and (v.get("BioSampleName") or v.get("Name")):
                    return str(v.get("BioSampleName") or v.get("Name"))
                if isinstance(v, str) and v:
                    return v
    return re.sub(r"_L\d+$", "", str(ds.get("Name") or ds.get("Id")))


def appsession_of(ds: Dict[str, Any]) -> Dict[str, Any]:
    a = ds.get("AppSession") or {}
    return a if isinstance(a, dict) else {"Id": str(a)}


def dataset_status(ds: Dict[str, Any]) -> str:
    """A dataset's upload status as BaseSpace reports it ("" if absent)."""
    return str(ds.get("UploadStatus") or ds.get("Status") or "").strip()


def dataset_done(ds: Dict[str, Any]) -> bool:
    return dataset_status(ds).lower() not in DATASET_NOT_DONE


def latest_generation(datasets: List[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    """Newest FASTQ generation among a run's datasets.

    Returns {"generation", "datasets", "time", "complete"} or None. `time` is
    the newest dataset creation time in the generation (epoch seconds): it is
    stable for a generation, so it doubles as the metadata timestamp.
    """
    groups: Dict[str, List[Dict[str, Any]]] = {}
    for ds in datasets:
        if ds.get("IsDeleted") or ds.get("IsFileDataDeleted"):
            continue
        if dataset_sample_name(ds).lower().startswith(UNDETERMINED):
            continue
        gid = str(appsession_of(ds).get("Id") or "none")
        groups.setdefault(gid, []).append(ds)
    if not groups:
        return None

    def gtime(items):
        a = appsession_of(items[0])
        return max([to_epoch(a.get("DateCreated"))] + [to_epoch(d.get("DateCreated")) for d in items])

    gid, items = max(groups.items(), key=lambda kv: (gtime(kv[1]), kv[0]))
    status = str(appsession_of(items[0]).get("ExecutionStatus") or "").lower()
    upload_ok = all(dataset_done(d) for d in items)
    return {
        "generation": gid,
        "datasets": sorted(items, key=lambda d: str(d.get("Id"))),
        "time": max(to_epoch(d.get("DateCreated")) for d in items) or gtime(items),
        "complete": status in APPSESSION_DONE and upload_ok,
    }


def fingerprint(generation: str, dataset_ids: Iterable[str], samplesheet_md5: str = "") -> str:
    h = hashlib.sha1()
    h.update(str(generation).encode())
    for i in sorted(str(x) for x in dataset_ids):
        h.update(b"|" + i.encode())
    h.update(b"#" + (samplesheet_md5 or "").encode())
    return h.hexdigest()[:16]


def pick_samplesheet(files: List[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    """The run's sample sheet: SampleSheet*.csv at the top level, newest first."""
    cands = [f for f in files if str(f.get("Name", "")).lower().startswith(SAMPLESHEET_PREFIX)
             and str(f.get("Name", "")).lower().endswith(".csv")]
    if not cands:
        return None
    top = [f for f in cands if "/" not in str(f.get("Path") or f.get("Name")).strip("/")]
    cands = top or cands
    return max(cands, key=lambda f: (to_epoch(f.get("DateCreated")), str(f.get("Name"))))


# ---------------------------------------------------------------------------
# Client
# ---------------------------------------------------------------------------
class BaseSpace:
    def __init__(self, env: Dict[str, str], session: Optional[requests.Session] = None,
                 timeout: int = 120, retries: int = 4):
        self.name = env["name"]
        self.api = env["api_server"].rstrip("/") + "/"
        self.token = env["access_token"]
        self.http = session or requests.Session()
        self.timeout = timeout
        self.retries = retries

    # ----- transport -----
    def _request(self, url: str, params=None, auth=True, stream=False, allow_redirects=True):
        headers = {"x-access-token": self.token} if auth else {}
        for attempt in range(1, self.retries + 1):
            try:
                r = self.http.get(url, params=params, headers=headers, timeout=self.timeout,
                                  stream=stream, allow_redirects=allow_redirects)
            except requests.RequestException:
                if attempt == self.retries:
                    raise
                time.sleep(2 ** attempt)
                continue
            if r.status_code in RETRY_STATUS and attempt < self.retries:
                time.sleep(int(r.headers.get("Retry-After", 2 ** attempt)))
                continue
            return r
        return r

    def get(self, path: str, params=None) -> Dict[str, Any]:
        r = self._request(urljoin(self.api, path.lstrip("/")), params=params)
        if r.status_code >= 400:
            raise RuntimeError(f"BaseSpace {self.name} GET {path} -> {r.status_code}: {r.text[:300]}")
        return r.json()

    def paged_v2(self, path: str, params=None, limit: int = 1000) -> Iterator[Dict[str, Any]]:
        offset = 0
        while True:
            p = dict(params or {}, offset=offset, limit=limit)
            data = self.get(path, p)
            items = data.get("Items") or []
            yield from items
            paging = data.get("Paging") or {}
            total = paging.get("TotalCount")
            offset += len(items)
            if not items or (offset >= int(total) if total is not None else len(items) < limit):
                return

    def paged_v1(self, path: str, params=None, limit: int = 1000) -> Iterator[Dict[str, Any]]:
        offset = 0
        while True:
            p = dict(params or {}, Offset=offset, Limit=limit)
            resp = self.get(path, p).get("Response") or {}
            items = resp.get("Items") or []
            yield from items
            total = resp.get("TotalCount")
            offset += len(items)
            if not items or (offset >= int(total) if total is not None else len(items) < limit):
                return

    # ----- runs -----
    def list_runs(self, since: int = 0, statuses: Optional[Tuple[str, ...]] = None) -> List[Dict[str, Any]]:
        """Runs created at or after `since` (epoch), newest first."""
        if statuses is None:
            statuses = tuple(config.settings().bs2res.run_statuses)
        out = []
        params = {"SortBy": "DateCreated", "SortDir": "Desc"}
        for run in self.paged_v1("v1pre3/users/current/runs", params, limit=200):
            if since and to_epoch(run.get("DateCreated")) < since:
                break
            if statuses and str(run.get("Status", "")) not in statuses:
                continue
            out.append(run)
        return out

    def get_run(self, run_id: str) -> Dict[str, Any]:
        return self.get(f"v1pre3/runs/{run_id}").get("Response") or {}

    def run_files(self, run_id: str, extensions: str = RUN_FILE_EXTENSIONS) -> List[Dict[str, Any]]:
        return list(self.paged_v2(f"v2/runs/{run_id}/files", {
            "recursive": "false", "extensions": extensions, "filehrefcontentresolution": "true"}))

    # ----- datasets -----
    def fastq_datasets(self, run_id: str, dataset_types: Optional[str] = None) -> List[Dict[str, Any]]:
        if dataset_types is None:
            dataset_types = config.settings().bs2res.dataset_types
        # No include=Properties: BaseSpace rejects it without a PropertyFilters
        # value, and dataset_sample_name() works from the dataset name.
        params = {"inputruns": run_id}
        if dataset_types:
            params["datasettypes"] = dataset_types
        return list(self.paged_v2("v2/datasets", params))

    def dataset_files(self, dataset_id: str) -> List[Dict[str, Any]]:
        return list(self.paged_v2(f"v2/datasets/{dataset_id}/files", {
            "extensions": ".fastq.gz", "filehrefcontentresolution": "true"}))

    # ----- content -----
    def _content_url(self, f: Dict[str, Any]) -> Tuple[str, bool]:
        """(url, needs_token). Resolved HrefContent is a pre-signed URL."""
        href = str(f.get("HrefContent") or "")
        if not href:
            fid = f.get("Id")
            return urljoin(self.api, f"v2/files/{fid}/content"), True
        if not href.startswith("http"):
            return urljoin(self.api, href.lstrip("/")), True
        return href, urlparse(href).netloc == urlparse(self.api).netloc

    def open_stream(self, f: Dict[str, Any], chunk_size: int = 8 * 1024 * 1024) -> Iterator[bytes]:
        """Yield the bytes of a BaseSpace file.

        API content URLs redirect to storage; the redirect is followed without
        the access token so it is never sent outside BaseSpace.
        """
        url, needs_token = self._content_url(f)
        r = self._request(url, auth=needs_token, stream=True, allow_redirects=not needs_token)
        hops = 0
        while r.is_redirect and hops < 5:
            url = r.headers["Location"]
            r.close()
            r = self._request(url, auth=False, stream=True)
            hops += 1
        if r.status_code >= 400:
            raise RuntimeError(f"BaseSpace {self.name}: download of {f.get('Name')} -> {r.status_code}")
        try:
            yield from r.iter_content(chunk_size=chunk_size)
        finally:
            r.close()

    def read_bytes(self, f: Dict[str, Any]) -> bytes:
        return b"".join(self.open_stream(f))

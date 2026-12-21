import json

import pytest

from bs2res import basespace as bs

ENV = {"name": "main", "api_server": "https://api.basespace.illumina.com/", "access_token": "TOKEN"}


class Resp:
    def __init__(self, status=200, body=None, headers=None, content=b""):
        self.status_code, self._body, self.headers, self._content = status, body, headers or {}, content
        self.text = json.dumps(body) if body is not None else ""

    @property
    def is_redirect(self):
        return self.status_code in (301, 302, 303, 307, 308)

    def json(self):
        return self._body

    def iter_content(self, chunk_size=1):
        yield self._content

    def close(self):
        pass


class Session:
    def __init__(self, handler):
        self.handler, self.calls = handler, []

    def get(self, url, params=None, headers=None, **kw):
        self.calls.append((url, dict(params or {}), dict(headers or {})))
        return self.handler(url, params or {}, headers or {})


def test_v1_runs_paging_stops_at_lookback_and_filters_status():
    pages = {0: [{"Id": "1", "Status": "Complete", "DateCreated": "2026-12-10T00:00:00Z"},
                 {"Id": "2", "Status": "Failed", "DateCreated": "2026-12-09T00:00:00Z"}],
             2: [{"Id": "3", "Status": "Complete", "DateCreated": "2026-12-08T00:00:00Z"},
                 {"Id": "4", "Status": "Complete", "DateCreated": "2026-11-01T00:00:00Z"}]}

    def handler(url, params, headers):
        assert headers["x-access-token"] == "TOKEN"
        items = pages.get(params["Offset"], [])
        return Resp(body={"Response": {"Items": items, "TotalCount": 4}})

    c = bs.BaseSpace(ENV, session=Session(handler))
    c_runs = c.list_runs(since=bs.to_epoch("2026-12-01T00:00:00Z"))
    assert [r["Id"] for r in c_runs] == ["1", "3"]


def test_v2_paging_uses_total_count():
    def handler(url, params, headers):
        n = params["offset"]
        items = [{"Id": f"d{n + i}"} for i in range(2)] if n < 3 else []
        return Resp(body={"Items": items[: 3 - n] if n < 3 else [], "Paging": {"TotalCount": 3}})

    c = bs.BaseSpace(ENV, session=Session(handler))
    assert [d["Id"] for d in c.paged_v2("v2/datasets", limit=2)] == ["d0", "d1", "d2"]


def test_content_redirect_never_carries_token():
    def handler(url, params, headers):
        if url.startswith("https://api.basespace"):
            assert headers.get("x-access-token") == "TOKEN"
            return Resp(302, headers={"Location": "https://bucket.s3.amazonaws.com/f?sig=1"})
        assert "x-access-token" not in headers
        return Resp(200, content=b"DATA")

    sess = Session(handler)
    c = bs.BaseSpace(ENV, session=sess)
    assert c.read_bytes({"Id": "99", "Name": "x"}) == b"DATA"          # unresolved -> v2/files/99/content
    assert sess.calls[0][0].endswith("v2/files/99/content")
    assert c.read_bytes({"Name": "y", "HrefContent": "https://bucket.s3.amazonaws.com/y?sig"}) == b"DATA"


def test_errors_and_environment_config(monkeypatch):
    c = bs.BaseSpace(ENV, session=Session(lambda *a: Resp(403, body={"Message": "no"})))
    with pytest.raises(RuntimeError, match="403"):
        c.get("v2/runs/1/files")
    monkeypatch.setenv("BASESPACE_ENVIRONMENTS", json.dumps({"environments": [ENV, {**ENV, "name": "euc1"}]}))
    assert [e["name"] for e in bs.load_environments()] == ["main", "euc1"]
    assert bs.get_environment("euc1")["api_server"].endswith("/")
    monkeypatch.setenv("BASESPACE_ENVIRONMENTS", json.dumps([ENV, ENV]))
    with pytest.raises(RuntimeError, match="Duplicate"):
        bs.load_environments()


def test_pick_samplesheet_prefers_top_level_newest():
    files = [{"Name": "SampleSheet.csv", "Path": "Old/SampleSheet.csv", "DateCreated": "2026-12-09T00:00:00Z"},
             {"Name": "SampleSheet.csv", "Path": "SampleSheet.csv", "DateCreated": "2026-12-01T00:00:00Z"},
             {"Name": "SampleSheetUsed.csv", "Path": "SampleSheetUsed.csv", "DateCreated": "2026-12-02T00:00:00Z"},
             {"Name": "RunInfo.xml", "Path": "RunInfo.xml"}]
    assert bs.pick_samplesheet(files)["Name"] == "SampleSheetUsed.csv"
    assert bs.pick_samplesheet([{"Name": "RunInfo.xml"}]) is None


def test_fastq_datasets_request_is_accepted_by_basespace():
    # BaseSpace returns BAD_REQUEST for include=Properties without PropertyFilters.
    sess = Session(lambda url, params, headers: Resp(body={"Items": [], "Paging": {"TotalCount": 0}}))
    bs.BaseSpace(ENV, session=sess).fastq_datasets("123", dataset_types="illumina.fastq.v1.8")
    url, params, _ = sess.calls[0]
    assert url.endswith("v2/datasets") and params["inputruns"] == "123"
    assert "include" not in params and params["datasettypes"] == "illumina.fastq.v1.8"

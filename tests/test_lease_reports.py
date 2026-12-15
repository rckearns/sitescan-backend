"""Broker market report import: fetch rules, AI extraction into candidates, review and batch add.
Mocked AI and HTTP; no network."""
import asyncio
import base64
import json
import sys
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest
from fastapi import HTTPException
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import StaticPool

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from app.models.database import Base, RenovationLead  # noqa: E402
from app.routers import renovations as ren  # noqa: E402
from app.services import lease_reports as lr  # noqa: E402

ADMIN = SimpleNamespace(id=1, email="admin@example.com")
PDF = b"%PDF-1.7 fake report"
AI_ANSWER = {
    "report": {"firm": "CBRE", "title": "Charleston Office Figures", "period": "Q2 2026"},
    "jobs": [
        {"title": "25 Calhoun St, 4th floor", "address": "25 Calhoun St", "city": "Charleston", "square_feet": "22,000",
         "status": "Upcoming vacancy", "expected_date": "2027-06-30", "tenant": "Acme Law (leaving)", "owner": "", "broker": "CBRE",
         "notes": "Acme Law is moving out mid-2027.", "quote": "Acme Law will vacate 22,000 SF at 25 Calhoun in Q2 2027."},
        {"title": "Faber Plaza", "address": "", "city": "North Charleston", "square_feet": 80000, "status": "Lease signed",
         "expected_date": "sometime", "tenant": "Boeing (moving in)", "notes": "Largest deal of the quarter.", "quote": "Boeing signed 80,000 SF."},
        {"title": "", "notes": "no name: dropped"},
        "not a job",
    ],
}


def run(coro):
    return asyncio.run(coro)


class FakeAI:
    def __init__(self, answers):
        self.answers, self.calls, self.messages = list(answers), [], self

    async def create(self, **kw):
        self.calls.append(kw)
        text = self.answers.pop(0)
        return SimpleNamespace(stop_reason="end_turn", content=[SimpleNamespace(type="thinking", thinking=""),
                                                                 SimpleNamespace(type="text", text=text)])


async def _db():
    engine = create_async_engine("sqlite+aiosqlite://", poolclass=StaticPool, connect_args={"check_same_thread": False})
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    return async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)


def test_extraction_sends_the_pdf_and_cleans_the_candidates():
    ai = FakeAI(["not json", json.dumps(AI_ANSWER)])            # the first answer is unusable: retried once
    out = run(lr.extract_leads(pdf=PDF, client=ai))
    assert len(ai.calls) == 2
    doc, ask = ai.calls[0]["messages"][0]["content"]
    assert doc["type"] == "document" and doc["source"]["media_type"] == "application/pdf"
    assert base64.standard_b64decode(doc["source"]["data"]) == PDF and ask["type"] == "text"
    calhoun, faber = out["jobs"]                                # nameless and malformed entries dropped
    assert (calhoun["square_feet"], calhoun["expected_date"], calhoun["tenant"]) == (22000.0, "2027-06-30", "Acme Law (leaving)")
    assert faber["expected_date"] is None and faber["owner"] == "" and faber["status"] == "Lease signed"
    assert lr.source_label(out["report"]) == "CBRE Charleston Office Figures Q2 2026"


def test_extraction_errors_are_reported_plainly():
    for kwargs in ({}, {"pdf": b"<html>not a pdf</html>"}):
        with pytest.raises(lr.ReportError):
            run(lr.extract_leads(client=FakeAI([]), **kwargs))
    with pytest.raises(lr.ReportError, match="couldn't read the report"):
        run(lr.extract_leads(text="A long report...", client=FakeAI(["nope", "still nope"])))
    text_call = FakeAI([json.dumps({"report": {}, "jobs": []})])
    assert run(lr.extract_leads(text="Vacancy rose to 8.1%.", client=text_call))["jobs"] == []
    assert "<report>" in text_call.calls[0]["messages"][0]["content"][0]["text"]


def test_fetch_only_takes_public_https_links_and_checks_each_redirect():
    def handler(request):
        if request.url.host == "broker.example":
            return httpx.Response(302, headers={"location": "https://cdn.example/report.pdf"})
        if request.url.host == "cdn.example":
            return httpx.Response(200, content=PDF)
        if request.url.host == "page.example":
            return httpx.Response(200, text="<html><script>x()</script><p>" + "Boeing signed 80,000 SF at Faber Plaza. " * 10 + "</p></html>")
        if request.url.host == "inward.example":
            return httpx.Response(302, headers={"location": "https://10.0.0.5/secret"})
        return httpx.Response(404)
    public = lambda host: not host.startswith("10.") and host != "localhost"     # noqa: E731

    async def get(url):
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as c:
            return await lr.fetch_report(url, client=c, public_host=public)
    assert run(get("https://broker.example/q2")) == (PDF, "")
    pdf, text = run(get("https://page.example/q2"))
    assert pdf is None and "Boeing signed" in text and "x()" not in text
    for bad in ("http://broker.example/q2", "https://localhost/x", "https://inward.example/x", "https://gone.example/x", "ftp://x"):
        with pytest.raises(lr.ReportError):
            run(get(bad))
    assert lr._is_public_host("127.0.0.1") is False


def test_import_returns_candidates_then_batch_adds_the_kept_ones(monkeypatch):
    real_extract = lr.extract_leads

    async def fake_extract(pdf=None, text="", client=None):
        assert pdf == PDF
        return await real_extract(pdf=pdf, client=FakeAI([json.dumps(AI_ANSWER)]))
    monkeypatch.setattr("app.services.lease_reports.extract_leads", fake_extract)

    async def go():
        sf = await _db()
        async with sf() as db:
            body = ren.ImportIn(pdf_base64=base64.b64encode(PDF).decode())
            first = await ren.import_report(body, ADMIN, db)
            assert (await db.execute(select(RenovationLead))).scalars().all() == []      # import saves nothing
            keep = [{k: v for k, v in c.items() if k in ren.LeadIn.model_fields} for c in first["candidates"][:1]]
            added = await ren.add_leads(ren.BatchIn(jobs=keep), ADMIN, db)
            again = await ren.import_report(body, ADMIN, db)
            listed = await ren.list_renovations(False, ADMIN, db)
            with pytest.raises(HTTPException):
                await ren.import_report(ren.ImportIn(pdf_base64="!!!not base64"), ADMIN, db)
        return first, added, again, listed
    first, added, again, listed = run(go())
    assert first["source"] == "CBRE Charleston Office Figures Q2 2026" and first["count"] == 2
    assert [c["already_added"] for c in first["candidates"]] == [False, False]
    assert added["added"] == 1 and added["items"][0]["source"] == first["source"] and added["items"][0]["expected_date"] == "2027-06-30"
    assert [c["already_added"] for c in again["candidates"]] == [True, False]            # the one just added is flagged
    assert [i["title"] for i in listed["items"] if i["kind"] == "manual"] == ["25 Calhoun St, 4th floor"]

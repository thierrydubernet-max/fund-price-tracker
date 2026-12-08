"""Parsing units plus end-to-end workflow runs with HTTP stubbed out."""

import asyncio
import base64
import json
from datetime import timedelta

import httpx
from mistralai.workflows.testing import create_test_worker

from support.http_clients import patch_http_send
from worker.workflows.fund_price import (
    FundDailyPriceWorkflow,
    FundPrice,
    append_csv_row,
    build_rfc822,
    extract_ft_price,
    extract_price,
    fetch_ft_price,
    fetch_fondsweb_price,
    fetch_morningstar_price,
    fetch_trustnet_price,
    http_get,
    record_price_github,
    send_price_email_api,
)

FT_HTML = """
<html><head>
<script type="application/json" id="__NEXT_DATA__">
{"props": {"tearsheet": {"summary": {"lastPrice": "2.4031", "currency": "GBP", "asOf": "2026-11-26"}}}}
</script>
</head><body><div>Price 2.4031 GBP</div></body></html>
"""

FT_QUOTE_HTML = """
<html><body><div class="mod-tearsheet-overview__quote"><ul class="mod-tearsheet-overview__quote__bar">
<li><span class="mod-ui-data-list__label" title="NAV">Price (GBP)</span><span class="mod-ui-data-list__value">2.44</span></li>
<li><span class="mod-ui-data-list__label">Today's Change</span><span class="mod-ui-data-list__value"><span class="mod-format--neg">-0.004 / -0.16%</span></span></li>
</ul><div class="mod-disclaimer">Data delayed at least 15 minutes, as of Nov 26 2026.</div></div></body></html>
"""

FT_INLINE_HTML = """
<html><head><script>window.__data = {"lastPrice": 240.31, "currency": "GBX", "lastPriceDate": "26 Nov 2026"};</script></head></html>
"""

FONDSWEB_HTML = """
<html><body><div class="nav">NAV vom 19.10.2026 &middot; 2,40 GBP</div>
<span>Letzte Ausschüttung: 0,03 GBP am 01.09.2026</span></body></html>
"""

ACTIVITIES = [
    http_get,
    fetch_ft_price,
    fetch_fondsweb_price,
    fetch_morningstar_price,
    fetch_trustnet_price,
    send_price_email_api,
    record_price_github,
]


def test_extract_ft_price_from_tearsheet_quote_block() -> None:
    price = extract_ft_price(FT_QUOTE_HTML, "LU1775981274", "GBP")
    assert price is not None
    assert price.price == 2.44
    assert price.currency == "GBP"
    assert price.as_of == "Nov 26 2026"
    assert price.change_pct == -0.16
    assert price.previous_price == 2.444
    assert price.source == "markets.ft.com"


def test_extract_price_from_ft_json_blob() -> None:
    price = extract_price(FT_HTML, "markets.ft.com", "LU1775981274", "GBP")
    assert price is not None
    assert price.price == 2.4031
    assert price.currency == "GBP"
    assert price.as_of == "2026-11-26"
    assert price.source == "markets.ft.com"


def test_extract_price_normalizes_gbx_to_gbp() -> None:
    price = extract_price(FT_INLINE_HTML, "markets.ft.com", "LU1775981274", "GBP")
    assert price is not None
    assert price.price == 2.4031
    assert price.currency == "GBP"
    assert price.as_of == "26 Nov 2026"


def test_extract_price_from_fondsweb_text() -> None:
    price = extract_price(FONDSWEB_HTML, "fondsweb.com", "LU1775981274", "GBP")
    assert price is not None
    assert price.price == 2.40
    assert price.currency == "GBP"
    assert price.as_of == "19.10.2026"


def test_extract_price_returns_none_without_price() -> None:
    assert (
        extract_price("<html><body>no data</body></html>", "x", "LU1775981274", "GBP")
        is None
    )


def test_build_rfc822() -> None:
    msg = build_rfc822(["a@b.c", "d@e.f"], "Sujet", "Corps")
    assert msg.startswith("To: a@b.c, d@e.f\r\nSubject: Sujet\r\n")
    assert msg.endswith("Corps")


def test_append_csv_row_creates_header_and_appends() -> None:
    price = FundPrice(
        isin="LU1775981274",
        source="markets.ft.com",
        price=2.44,
        currency="GBP",
        as_of="Nov 26 2026",
    )
    csv_text = append_csv_row(None, "2026-11-27T07:00:00+00:00", price)
    assert csv_text.splitlines()[0].startswith("date_utc,isin,price")
    assert "LU1775981274,2.44,GBP,Nov 26 2026" in csv_text
    csv_text2 = append_csv_row(csv_text, "2026-11-28T07:00:00+00:00", price)
    assert len(csv_text2.splitlines()) == 3  # header + 2 rows
    assert csv_text2.splitlines()[0].startswith("date_utc,isin,price")


async def _ft_only_send(
    self: httpx.AsyncClient, request: httpx.Request, **kwargs
) -> httpx.Response:
    if "markets.ft.com" in str(request.url):
        return httpx.Response(200, text=FT_QUOTE_HTML, request=request)
    return httpx.Response(404, text="not stubbed", request=request)


async def test_workflow_fetches_price_from_ft(monkeypatch, temporal_env) -> None:
    patch_http_send(monkeypatch, _ft_only_send)

    async with create_test_worker(
        temporal_env,
        workflows=[FundDailyPriceWorkflow],
        activities=ACTIVITIES,
    ):
        handle = await temporal_env.client.start_workflow(
            "fund-daily-price",
            {
                "isin": "LU1775981274",
                "currency": "GBP",
                "email_to": [],
                "send_email": False,
                "record_github": False,
            },
            id="test-fund-daily-price",
            task_queue="test-task-queue",
            execution_timeout=timedelta(seconds=30),
        )
        result = await asyncio.wait_for(handle.result(), timeout=45)

    assert result["price"]["isin"] == "LU1775981274"
    assert result["price"]["price"] == 2.44
    assert result["price"]["currency"] == "GBP"
    assert result["price"]["source"] == "markets.ft.com"
    assert result["price"]["as_of"] == "Nov 26 2026"
    assert result["email_sent"] is False
    assert result["github_recorded"] is False


async def test_workflow_falls_back_when_ft_fails(monkeypatch, temporal_env) -> None:
    async def fake_send(
        self: httpx.AsyncClient, request: httpx.Request, **kwargs
    ) -> httpx.Response:
        url = str(request.url)
        if "fondsweb.com" in url:
            return httpx.Response(200, text=FONDSWEB_HTML, request=request)
        return httpx.Response(503, text="boom", request=request)

    patch_http_send(monkeypatch, fake_send)

    async with create_test_worker(
        temporal_env,
        workflows=[FundDailyPriceWorkflow],
        activities=ACTIVITIES,
    ):
        handle = await temporal_env.client.start_workflow(
            "fund-daily-price",
            {
                "isin": "LU1775981274",
                "currency": "GBP",
                "email_to": [],
                "send_email": False,
                "record_github": False,
            },
            id="test-fund-daily-price-fallback",
            task_queue="test-task-queue",
            execution_timeout=timedelta(seconds=30),
        )
        result = await asyncio.wait_for(handle.result(), timeout=45)

    assert result["price"]["source"] == "fondsweb.com"
    assert result["price"]["price"] == 2.40


async def test_workflow_sends_email_via_gmail_api(monkeypatch, temporal_env) -> None:
    monkeypatch.setenv("GMAIL_CLIENT_ID", "cid")
    monkeypatch.setenv("GMAIL_CLIENT_SECRET", "csecret")
    monkeypatch.setenv("GMAIL_REFRESH_TOKEN", "rtoken")
    sent_payloads: list[dict] = []

    async def fake_send(
        self: httpx.AsyncClient, request: httpx.Request, **kwargs
    ) -> httpx.Response:
        url = str(request.url)
        if "markets.ft.com" in url:
            return httpx.Response(200, text=FT_QUOTE_HTML, request=request)
        if "oauth2.googleapis.com/token" in url:
            return httpx.Response(
                200, json={"access_token": "access-tok"}, request=request
            )
        if "gmail.googleapis.com" in url:
            sent_payloads.append(json.loads(request.content.decode()))
            assert request.headers["Authorization"] == "Bearer access-tok"
            return httpx.Response(200, json={"id": "msg-123"}, request=request)
        return httpx.Response(404, text="not stubbed", request=request)

    patch_http_send(monkeypatch, fake_send)

    async with create_test_worker(
        temporal_env,
        workflows=[FundDailyPriceWorkflow],
        activities=ACTIVITIES,
    ):
        handle = await temporal_env.client.start_workflow(
            "fund-daily-price",
            {
                "isin": "LU1775981274",
                "currency": "GBP",
                "email_to": ["thierry.dubernet@gmail.com"],
                "send_email": True,
                "record_github": False,
            },
            id="test-fund-daily-price-email",
            task_queue="test-task-queue",
            execution_timeout=timedelta(seconds=30),
        )
        result = await asyncio.wait_for(handle.result(), timeout=45)

    assert result["email_sent"] is True
    assert result["email_message_id"] == "msg-123"
    assert result["email_error"] is None
    raw = base64.urlsafe_b64decode(sent_payloads[0]["raw"] + "==").decode()
    assert "thierry.dubernet@gmail.com" in raw
    assert "2.44 GBP" in raw


async def test_workflow_sends_email_via_smtp_app_password(
    monkeypatch, temporal_env
) -> None:
    import smtplib

    monkeypatch.setenv("GMAIL_ADDRESS", "thierry.dubernet@gmail.com")
    monkeypatch.setenv("GMAIL_APP_PASSWORD", "abcd efgh ijkl mnop")
    monkeypatch.delenv("GMAIL_CLIENT_ID", raising=False)
    monkeypatch.delenv("GMAIL_CLIENT_SECRET", raising=False)
    monkeypatch.delenv("GMAIL_REFRESH_TOKEN", raising=False)
    sent: list[tuple[str, list[str], str]] = []

    class FakeSMTP:
        def __init__(self, host, port, timeout=None):
            self.host, self.port = host, port

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def starttls(self):
            pass

        def login(self, address, password):
            assert address == "thierry.dubernet@gmail.com"
            assert password == "abcd efgh ijkl mnop"

        def send_message(self, message):
            sent.append(message.as_string())

    monkeypatch.setattr(smtplib, "SMTP", FakeSMTP)
    patch_http_send(monkeypatch, _ft_only_send)

    async with create_test_worker(
        temporal_env,
        workflows=[FundDailyPriceWorkflow],
        activities=ACTIVITIES,
    ):
        handle = await temporal_env.client.start_workflow(
            "fund-daily-price",
            {
                "isin": "LU1775981274",
                "currency": "GBP",
                "email_to": ["thierry.dubernet@gmail.com"],
                "send_email": True,
                "record_github": False,
            },
            id="test-fund-daily-price-smtp",
            task_queue="test-task-queue",
            execution_timeout=timedelta(seconds=30),
        )
        result = await asyncio.wait_for(handle.result(), timeout=45)

    assert result["email_sent"] is True
    assert result["email_message_id"] == "smtp-sent"
    assert len(sent) == 1
    import email as email_lib

    parsed = email_lib.message_from_string(sent[0])
    assert parsed["From"] == "thierry.dubernet@gmail.com"
    assert parsed["To"] == "thierry.dubernet@gmail.com"
    assert "VL quotidien" in parsed["Subject"]
    payload = parsed.get_payload(decode=True).decode("utf-8")
    assert "2.44 GBP" in payload


async def test_workflow_records_price_to_github(monkeypatch, temporal_env) -> None:
    monkeypatch.setenv("GITHUB_PAT", "pat-123")
    put_payloads: list[dict] = []

    async def fake_send(
        self: httpx.AsyncClient, request: httpx.Request, **kwargs
    ) -> httpx.Response:
        url = str(request.url)
        if "markets.ft.com" in url:
            return httpx.Response(200, text=FT_QUOTE_HTML, request=request)
        if request.method == "GET" and "api.github.com" in url:
            return httpx.Response(404, json={"message": "Not Found"}, request=request)
        if request.method == "PUT" and "api.github.com" in url:
            put_payloads.append(json.loads(request.content.decode()))
            assert request.headers["Authorization"] == "Bearer pat-123"
            return httpx.Response(
                201, json={"content": {"sha": "newsha"}}, request=request
            )
        return httpx.Response(404, text="not stubbed", request=request)

    patch_http_send(monkeypatch, fake_send)

    async with create_test_worker(
        temporal_env,
        workflows=[FundDailyPriceWorkflow],
        activities=ACTIVITIES,
    ):
        handle = await temporal_env.client.start_workflow(
            "fund-daily-price",
            {
                "isin": "LU1775981274",
                "currency": "GBP",
                "email_to": [],
                "send_email": False,
                "record_github": True,
                "github_repo": "thierrydubernet-max/fund-price-tracker",
                "github_branch": "main",
                "prices_path": "prices.csv",
            },
            id="test-fund-daily-price-github",
            task_queue="test-task-queue",
            execution_timeout=timedelta(seconds=30),
        )
        result = await asyncio.wait_for(handle.result(), timeout=45)

    assert result["github_recorded"] is True
    assert result["github_error"] is None
    csv_text = base64.b64decode(put_payloads[0]["content"]).decode()
    assert csv_text.splitlines()[0].startswith("date_utc,isin,price")
    assert "LU1775981274,2.44,GBP,Nov 26 2026" in csv_text

"""Daily price (NAV) extraction for a Luxembourg UCITS fund share class.

Primary source is the Financial Times tearsheet the user pointed at
(``markets.ft.com/data/funds/tearsheet/summary?s=<ISIN>:<CCY>``); fondsweb, Morningstar and
Trustnet serve as fallbacks. All network I/O lives in activities; parsing helpers are pure.

Delivery (both work unattended, i.e. from the scheduled 08:00 run, because they read workspace
secrets bound to the deployment as env vars — the built-in gmail/github_app connectors are
OAuth2-only and hold user credentials only):

- e-mail via the Gmail REST API, using a Google refresh token stored as workspace secrets
  (``GMAIL_CLIENT_ID`` / ``GMAIL_CLIENT_SECRET`` / ``GMAIL_REFRESH_TOKEN``);
- a CSV history row appended to ``prices.csv`` in the GitHub repo via the REST API, using a
  PAT stored as the ``GITHUB_PAT`` workspace secret.
"""

import asyncio
import base64
import csv
import io
import json
import os
import re
import smtplib
from datetime import timedelta
from email.message import EmailMessage
from email.utils import formatdate, make_msgid

import pydantic

import mistralai.workflows as workflows

with workflows.workflow.unsafe.imports_passed_through():
    import httpx

DEFAULT_ISIN = "LU1775981274"
DEFAULT_CURRENCY = "GBP"
FUND_NAME = "Invesco Sterling Bond Fund A Quarterly Distribution GBP"

FT_TEARSHEET_URL = (
    "https://markets.ft.com/data/funds/tearsheet/summary?s={isin}:{currency}"
)
FONDSWEB_URL = "https://www.fondsweb.com/ch/{isin}"
MORNINGSTAR_URL = (
    "https://www.morningstar.co.uk/uk/funds/snapshot/snapshot.aspx?id=F000010P2M"
)
TRUSTNET_URL = (
    "https://www.trustnet.com/factsheets/B/P1FH/invesco-sterling-bond-a-qd-inc-gbp"
)

GITHUB_API = "https://api.github.com"
GMAIL_TOKEN_URL = "https://oauth2.googleapis.com/token"
GMAIL_SEND_URL = "https://gmail.googleapis.com/gmail/v1/users/me/messages/send"

USER_AGENT = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
)

CSV_HEADER = "date_utc,isin,price,currency,as_of,previous_price,change_pct,source"

_PENCE_CURRENCIES = {"GBX", "P", "PENCE", "PENNY"}

_PRIORITY_PRICE_KEYS = (
    "lastprice",
    "last_price",
    "lastnav",
    "last_nav",
    "unitprice",
    "unit_price",
)
_OTHER_PRICE_KEYS = ("nav", "price", "close", "value")
_DATE_KEYS = (
    "asof",
    "as_of",
    "lastpricedate",
    "last_price_date",
    "valuedate",
    "date",
    "time",
    "timestamp",
)
_CURRENCY_KEYS = ("currency", "currencycode", "currencyid")

_PRICE_TEXT_RE = re.compile(
    r"(?i)(?:price|nav|kurs|close|valor).{0,120}?([0-9]+[.,][0-9]{2,4})\s*(GBX|GBP|p|pence)\b",
    re.S,
)
_DATE_TEXT_RE = re.compile(
    r"(?i)(?:as at|as of|vom|stand|date)[:\s]{0,20}"
    r"(\d{4}-\d{2}-\d{2}|\d{2}[./-]\d{2}[./-]\d{4}|\d{1,2}\s+[A-Za-z]{3,9}\.?\s+\d{4})"
)
_JSON_PRICE_RE = re.compile(
    r'"(?:lastPrice|last_price|lastNav|price|nav|close)"\s*:\s*"?([0-9]+(?:[.,][0-9]+)?)"?'
)
_JSON_DATE_RE = re.compile(
    r'"(?:asOf|as_of|lastPriceDate|valueDate|date)"\s*:\s*"([^"]+)"'
)
_JSON_CURRENCY_RE = re.compile(r'"currency(?:Code|Id)?"\s*:\s*"([A-Za-z]{3})"')
_CHANGE_PCT_RE = re.compile(
    r"(?i)(?:day change|variation)[^0-9]{0,40}\(?\s*([+-]?[0-9]+(?:[.,][0-9]+)?)\s*%"
)

# markets.ft.com tearsheet quote block, e.g.:
# <span class="mod-ui-data-list__label" ...>Price (GBP)</span><span class="mod-ui-data-list__value">2.44</span>
# <span class="mod-ui-data-list__label" ...>Today's Change</span>...-0.004 / -0.16%
# <div class="mod-disclaimer">Data delayed at least 15 minutes, as of Nov 26 2026.</div>
_FT_PRICE_RE = re.compile(
    r'mod-ui-data-list__label"[^>]*>\s*Price\s*\(([A-Z]{3})\)\s*</span>'
    r'\s*<span class="mod-ui-data-list__value">\s*([0-9]+(?:[.,][0-9]+)?)\s*</span>'
)
_FT_CHANGE_RE = re.compile(
    r"Today's Change</span><span class=\"mod-ui-data-list__value\">.*?"
    r"([+-]?[0-9]+(?:[.,][0-9]+)?)\s*/\s*([+-]?[0-9]+(?:[.,][0-9]+)?)\s*%",
    re.S,
)
_FT_DATE_RE = re.compile(r"(?i)as of\s+([A-Za-z]{3,9}\.?\s+\d{1,2},?\s+\d{4})")


class FundPriceInput(pydantic.BaseModel):
    isin: str = DEFAULT_ISIN
    currency: str = DEFAULT_CURRENCY
    email_to: list[str] = []
    send_email: bool = True
    record_github: bool = True
    github_repo: str = "thierrydubernet-max/fund-price-tracker"
    github_branch: str = "main"
    prices_path: str = "prices.csv"


class FundPrice(pydantic.BaseModel):
    isin: str
    source: str
    price: float
    currency: str
    as_of: str | None = None
    previous_price: float | None = None
    change_pct: float | None = None


class FundPriceReport(pydantic.BaseModel):
    price: FundPrice
    email_sent: bool = False
    email_message_id: str | None = None
    email_error: str | None = None
    github_recorded: bool = False
    github_error: str | None = None


def _to_float(value: object) -> float | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    if not isinstance(value, str):
        return None
    text = value.strip().replace(" ", "").replace(" ", "")
    if not text:
        return None
    if "," in text and "." in text:
        text = text.replace(",", "")
    elif "," in text:
        text = text.replace(",", ".")
    try:
        return float(text)
    except ValueError:
        return None


def _walk_json(node: object, found: list[tuple[int, dict[str, object]]]) -> None:
    if isinstance(node, dict):
        lowered = {str(key).lower(): value for key, value in node.items()}
        for priority, keys in ((0, _PRIORITY_PRICE_KEYS), (1, _OTHER_PRICE_KEYS)):
            for key in keys:
                price = _to_float(lowered.get(key))
                if price is not None and 0 < price < 1_000_000:
                    entry: dict[str, object] = {"price": price}
                    for date_key in _DATE_KEYS:
                        if isinstance(lowered.get(date_key), str):
                            entry["as_of"] = lowered[date_key]
                            break
                    for currency_key in _CURRENCY_KEYS:
                        if isinstance(lowered.get(currency_key), str):
                            entry["currency"] = str(lowered[currency_key]).upper()
                            break
                    found.append((priority, entry))
                    break
            else:
                continue
            break
        for value in node.values():
            _walk_json(value, found)
    elif isinstance(node, list):
        for item in node:
            _walk_json(item, found)


def _normalize(
    price: float, currency: str | None, currency_hint: str
) -> tuple[float, str]:
    currency = (currency or currency_hint).upper()
    if currency in _PENCE_CURRENCIES:
        return round(
            price / 100.0, 6
        ), "GBP" if currency_hint.upper() == "GBP" else currency
    return round(price, 6), currency


def extract_ft_price(html: str, isin: str, currency_hint: str) -> FundPrice | None:
    """Parse the server-rendered quote block of a markets.ft.com fund tearsheet."""
    price_match = _FT_PRICE_RE.search(html)
    if price_match is None:
        return None
    raw_price = _to_float(price_match.group(2))
    if raw_price is None:
        return None
    price, currency = _normalize(raw_price, price_match.group(1), currency_hint)
    as_of_match = _FT_DATE_RE.search(html)
    as_of = as_of_match.group(1).strip() if as_of_match else None
    change_pct: float | None = None
    previous_price: float | None = None
    change_match = _FT_CHANGE_RE.search(html)
    if change_match is not None:
        change_amount = _to_float(change_match.group(1))
        change_pct = _to_float(change_match.group(2))
        if change_amount is not None:
            previous_price = round(price - change_amount, 6)
    return FundPrice(
        isin=isin,
        source="markets.ft.com",
        price=price,
        currency=currency,
        as_of=as_of,
        previous_price=previous_price,
        change_pct=change_pct,
    )


def extract_price(
    html: str, source: str, isin: str, currency_hint: str
) -> FundPrice | None:
    """Pull the latest price and its date out of a fund page's HTML, or return None."""
    entries: list[tuple[int, dict[str, object]]] = []
    for blob in re.findall(
        r'<script[^>]*type="application/(?:ld\+)?json"[^>]*>(.*?)</script>',
        html,
        re.S | re.I,
    ):
        try:
            _walk_json(json.loads(blob), entries)
        except (ValueError, TypeError):
            continue

    price: float | None = None
    as_of: str | None = None
    currency: str | None = None
    if entries:
        entries.sort(key=lambda item: item[0])
        best = entries[0][1]
        price = float(best["price"])
        as_of = best.get("as_of") if isinstance(best.get("as_of"), str) else None
        raw_currency = best.get("currency")
        currency = raw_currency if isinstance(raw_currency, str) else None
    else:
        json_match = _JSON_PRICE_RE.search(html)
        if json_match is not None:
            price = _to_float(json_match.group(1))
            json_date = _JSON_DATE_RE.search(html)
            json_currency = _JSON_CURRENCY_RE.search(html)
            as_of = json_date.group(1) if json_date else None
            currency = json_currency.group(1).upper() if json_currency else None
        else:
            text_match = _PRICE_TEXT_RE.search(html)
            if text_match is None:
                return None
            price = _to_float(text_match.group(1))
            raw_currency = text_match.group(2)
            currency = raw_currency.upper() if raw_currency else None
            window = html[text_match.end() : text_match.end() + 300]
            date_match = _DATE_TEXT_RE.search(window) or _DATE_TEXT_RE.search(html)
            if date_match:
                as_of = date_match.group(1)
    if price is None:
        return None

    normalized_price, normalized_currency = _normalize(price, currency, currency_hint)
    change_pct: float | None = None
    change_match = _CHANGE_PCT_RE.search(html)
    if change_match is not None:
        change_pct = _to_float(change_match.group(1))
    return FundPrice(
        isin=isin,
        source=source,
        price=normalized_price,
        currency=normalized_currency,
        as_of=as_of,
        change_pct=change_pct,
    )


def build_rfc822(to: list[str], subject: str, body: str) -> str:
    """Minimal plain-text RFC 822 message."""
    return "\r\n".join(
        [
            f"To: {', '.join(to)}",
            f"Subject: {subject}",
            "MIME-Version: 1.0",
            'Content-Type: text/plain; charset="UTF-8"',
            "",
            body,
        ]
    )


def _b64url(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).decode("ascii").rstrip("=")


def append_csv_row(existing: str | None, row_date: str, price: FundPrice) -> str:
    """Append one price row to the CSV history, creating the header when the file is new."""
    rows: list[list[str]] = []
    if existing and existing.strip():
        rows = list(csv.reader(io.StringIO(existing)))
        if rows and rows[0] and rows[0][0] == "date_utc":
            rows = rows[1:]
    out = io.StringIO()
    writer = csv.writer(out, lineterminator="\n")
    writer.writerow(CSV_HEADER.split(","))
    for row in rows:
        writer.writerow(row)
    writer.writerow(
        [
            row_date,
            price.isin,
            f"{price.price:g}",
            price.currency,
            price.as_of or "",
            "" if price.previous_price is None else f"{price.previous_price:g}",
            "" if price.change_pct is None else f"{price.change_pct:g}",
            price.source,
        ]
    )
    return out.getvalue()


@workflows.activity(
    name="http-get",
    start_to_close_timeout=timedelta(seconds=60),
    retry_policy_max_attempts=3,
)
async def http_get(url: str) -> str:
    headers = {
        "User-Agent": USER_AGENT,
        "Accept": "text/html,application/xhtml+xml,application/json;q=0.9,*/*;q=0.8",
        "Accept-Language": "en-GB,en;q=0.9",
    }
    async with httpx.AsyncClient(
        timeout=45.0, follow_redirects=True, headers=headers
    ) as client:
        response = await client.get(url)
    response.raise_for_status()
    return response.text


@workflows.activity(
    name="fetch-ft-price",
    start_to_close_timeout=timedelta(seconds=90),
    retry_policy_max_attempts=2,
)
async def fetch_ft_price(isin: str, currency: str) -> FundPrice | None:
    html = await http_get(FT_TEARSHEET_URL.format(isin=isin, currency=currency))
    return extract_ft_price(html, isin, currency) or extract_price(
        html, source="markets.ft.com", isin=isin, currency_hint=currency
    )


@workflows.activity(
    name="fetch-fondsweb-price",
    start_to_close_timeout=timedelta(seconds=90),
    retry_policy_max_attempts=2,
)
async def fetch_fondsweb_price(isin: str, currency: str) -> FundPrice | None:
    html = await http_get(FONDSWEB_URL.format(isin=isin))
    return extract_price(html, source="fondsweb.com", isin=isin, currency_hint=currency)


@workflows.activity(
    name="fetch-morningstar-price",
    start_to_close_timeout=timedelta(seconds=90),
    retry_policy_max_attempts=2,
)
async def fetch_morningstar_price(isin: str, currency: str) -> FundPrice | None:
    html = await http_get(MORNINGSTAR_URL)
    return extract_price(
        html, source="morningstar.co.uk", isin=isin, currency_hint=currency
    )


@workflows.activity(
    name="fetch-trustnet-price",
    start_to_close_timeout=timedelta(seconds=90),
    retry_policy_max_attempts=2,
)
async def fetch_trustnet_price(isin: str, currency: str) -> FundPrice | None:
    html = await http_get(TRUSTNET_URL)
    return extract_price(html, source="trustnet.com", isin=isin, currency_hint=currency)


@workflows.activity(
    name="send-price-email-api",
    start_to_close_timeout=timedelta(seconds=60),
    retry_policy_max_attempts=2,
)
async def send_price_email_api(to: list[str], subject: str, body: str) -> str | None:
    """Send the daily price by e-mail.

    Preferred path: SMTP with a Gmail app password (``GMAIL_APP_PASSWORD``), which never
    expires — unlike OAuth refresh tokens, which Google invalidates after ~7 days while the
    app stays in "Testing" (unverified) mode.

    Fallback: Gmail REST API with the OAuth refresh token from workspace secrets
    (``GMAIL_CLIENT_ID`` / ``GMAIL_CLIENT_SECRET`` / ``GMAIL_REFRESH_TOKEN``).
    """
    address = os.environ.get("GMAIL_ADDRESS", "thierry.dubernet@gmail.com")
    app_password = os.environ.get("GMAIL_APP_PASSWORD")
    if app_password:
        return await _send_via_smtp(address, app_password, to, subject, body)

    client_id = os.environ.get("GMAIL_CLIENT_ID")
    client_secret = os.environ.get("GMAIL_CLIENT_SECRET")
    refresh_token = os.environ.get("GMAIL_REFRESH_TOKEN")
    if not (client_id and client_secret and refresh_token):
        raise RuntimeError(
            "no e-mail credential bound: set GMAIL_APP_PASSWORD (SMTP, recommended) or "
            "GMAIL_CLIENT_ID / GMAIL_CLIENT_SECRET / GMAIL_REFRESH_TOKEN (OAuth)"
        )
    async with httpx.AsyncClient(timeout=30.0) as client:
        token_resp = await client.post(
            GMAIL_TOKEN_URL,
            data={
                "client_id": client_id,
                "client_secret": client_secret,
                "refresh_token": refresh_token,
                "grant_type": "refresh_token",
            },
        )
        if token_resp.status_code != 200:
            raise RuntimeError(
                f"google token exchange failed: HTTP {token_resp.status_code} "
                f"{token_resp.text[:300]}"
            )
        access_token = token_resp.json()["access_token"]
        raw = _b64url(build_rfc822(to, subject, body).encode("utf-8"))
        send_resp = await client.post(
            GMAIL_SEND_URL,
            headers={"Authorization": f"Bearer {access_token}"},
            json={"raw": raw},
        )
        if send_resp.status_code != 200:
            raise RuntimeError(
                f"gmail send failed: HTTP {send_resp.status_code} {send_resp.text[:300]}"
            )
        return send_resp.json().get("id")


def _smtp_send(
    address: str, password: str, to: list[str], subject: str, body: str
) -> str:
    # EmailMessage encodes non-ASCII headers (RFC 2047) and body (quoted-printable),
    # so the em dash in the subject and accents in the body survive SMTP's ASCII path.
    message = EmailMessage()
    message["From"] = address
    message["To"] = ", ".join(to)
    message["Subject"] = subject
    message["Date"] = formatdate(localtime=True)
    message["Message-ID"] = make_msgid(domain="fund-price-tracker")
    message.set_content(body)
    with smtplib.SMTP("smtp.gmail.com", 587, timeout=30) as server:
        server.starttls()
        server.login(address, password)
        server.send_message(message)
    return "smtp-sent"


async def _send_via_smtp(
    address: str, password: str, to: list[str], subject: str, body: str
) -> str:
    return await asyncio.to_thread(_smtp_send, address, password, to, subject, body)


@workflows.activity(
    name="record-price-github",
    start_to_close_timeout=timedelta(seconds=60),
    retry_policy_max_attempts=2,
)
async def record_price_github(
    repo: str, branch: str, path: str, row_date: str, price: FundPrice
) -> bool:
    """Append the price to the CSV history file in the GitHub repo via the REST API."""
    pat = os.environ.get("GITHUB_PAT")
    if not pat:
        raise RuntimeError("GITHUB_PAT is not bound to the deployment")
    headers = {
        "Authorization": f"Bearer {pat}",
        "Accept": "application/vnd.github+json",
        "User-Agent": "fund-price-tracker",
    }
    async with httpx.AsyncClient(timeout=30.0, headers=headers) as client:
        get_resp = await client.get(
            f"{GITHUB_API}/repos/{repo}/contents/{path}", params={"ref": branch}
        )
        existing_text: str | None = None
        sha: str | None = None
        if get_resp.status_code == 200:
            payload = get_resp.json()
            sha = payload.get("sha")
            existing_text = base64.b64decode(payload["content"]).decode("utf-8")
        elif get_resp.status_code != 404:
            get_resp.raise_for_status()
        csv_text = append_csv_row(existing_text, row_date, price)
        body: dict[str, object] = {
            "message": f"chore: VL {price.isin} = {price.price:g} {price.currency} ({price.as_of or row_date})",
            "content": base64.b64encode(csv_text.encode("utf-8")).decode("ascii"),
            "branch": branch,
        }
        if sha:
            body["sha"] = sha
        put_resp = await client.put(
            f"{GITHUB_API}/repos/{repo}/contents/{path}", json=body
        )
        put_resp.raise_for_status()
        return True


def compose_email(price: FundPrice) -> tuple[str, str]:
    as_of = f" au {price.as_of}" if price.as_of else ""
    subject = f"VL quotidien — {FUND_NAME} ({price.isin}) : {price.price:g} {price.currency}{as_of}"
    change = (
        f"{price.change_pct:+.2f} % sur la journée"
        if price.change_pct is not None
        else "variation non disponible"
    )
    body = "\n".join(
        [
            "Bonjour,",
            "",
            f"Voici le prix (VL) du jour pour {FUND_NAME} :",
            "",
            f"  ISIN        : {price.isin}",
            f"  VL          : {price.price:g} {price.currency}{as_of}",
            f"  VL précédent: {price.previous_price:g}"
            if price.previous_price is not None
            else "  VL précédent: n/a",
            f"  Variation   : {change}",
            f"  Source      : {price.source}",
            "",
            "Ce relevé est effectué automatiquement chaque jour à 08:00 (Europe/Paris).",
        ]
    )
    return subject, body


@workflows.workflow.define(name="fund-daily-price")
class FundDailyPriceWorkflow:
    @workflows.workflow.entrypoint
    async def run(self, input: FundPriceInput) -> FundPriceReport:
        attempts: list[str] = []
        price: FundPrice | None = None
        for fetch in (
            fetch_ft_price,
            fetch_fondsweb_price,
            fetch_morningstar_price,
            fetch_trustnet_price,
        ):
            try:
                price = await fetch(input.isin, input.currency)
            except Exception as exc:
                attempts.append(f"{fetch.__name__}: {exc}")
                price = None
            if price is not None:
                break
        if price is None:
            raise workflows.WorkflowError(
                f"aucun prix trouvé pour {input.isin} sur les sources interrogées",
                *attempts,
                non_retryable=True,
            )
        report = FundPriceReport(price=price)
        now = workflows.workflow.now().isoformat()
        if input.record_github:
            try:
                report.github_recorded = await record_price_github(
                    input.github_repo,
                    input.github_branch,
                    input.prices_path,
                    now,
                    price,
                )
            except Exception as exc:
                report.github_error = _root_cause(exc)
        if input.send_email and input.email_to:
            subject, body = compose_email(price)
            try:
                report.email_message_id = await send_price_email_api(
                    input.email_to, subject, body
                )
                report.email_sent = True
            except Exception as exc:
                report.email_error = _root_cause(exc)
        return report


def _root_cause(exc: BaseException) -> str:
    """Unwrap Temporal's ActivityError so the report shows the real cause."""
    cause = exc
    while cause.__cause__ is not None:
        cause = cause.__cause__
    return f"{type(cause).__name__}: {cause}"

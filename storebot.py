#!/usr/bin/env python3
"""storebot — Telegram bot that tells Marcus the moment a sale lands.

Long-polls a dedicated Telegram bot. One job: pings the chat when money lands.

  - Live sales: every App Store record sends its Server Notifications to the
    Midgar ledger, which queues each sale. storebot drains that queue (default
    every 300 s) and pings per-sale detail: product, price, buyer's country,
    new vs renewal vs trial conversion, first-of-day and first-ever markers:

      🆕 🇫🇮 Solar Beam · Premium (Annual): +€39.99
      🌱 🔁 Helia · Pro (Monthly): +$9.99
      🆕 🐣 first-ever 🌅 1st today 🇩🇪 Pay Day · Pro (Annual): +€59.99

    A sale is pinged once per App Store transaction id. The first drain
    acknowledges the backlog without pinging. Which apps have ever sold is
    seeded once from Apple's SALES reports, keyed by short app name.

  - Everything else Apple-side (paid-app downloads, plus IAPs/subscriptions of
    any app whose notifications do not reach the ledger): checks the App Store
    SALES report once a day and pings every revenue row. Rows of apps the
    ledger reports live are suppressed so nothing double-pings. Apple publishes
    DAILY reports with ~1 day lag and an unpredictable hour, so it retries
    until the report lands.

  - App reviews: polls App Store Connect customerReviews and pings every new
    written review (default every 10 min), then sweeps per-storefront rating
    counts (public iTunes lookup — the ASC API exposes none) so stars-only
    ratings ping too; a written review is subtracted from its storefront's
    count delta, so nothing double-pings. The lookup's count wobbles, so the
    diff runs against a high-water baseline and lower reads are absorbed.

Refunds are tracked silently. Control commands: /status, /coverage, /help.

Other programs send through this bot's token and may put inline buttons under
their messages. Telegram lets one process poll a bot, so storebot receives the
taps and hands each to the program named before the first colon of the
button's data: "rounds:..." runs `rounds callback` with the callback query as
JSON on stdin, and that program answers the tap itself.

Config (both files parsed by the bot itself; sourceable `export KEY=value` and
plain KEY=value lines accepted):
  ~/.config/storebot/secrets.env   STOREBOT_TOKEN, STOREBOT_CHAT_IDS,
                                   STOREBOT_DIGEST_HOUR (default 9, App Store check hour),
                                   STOREBOT_SALES_SECONDS (default 1800),
                                   STOREBOT_REVIEW_SECONDS (default 1800),
                                   STOREBOT_LEDGER_URL (Midgar ledger, e.g. https://api.midgarcorp.cc/v1/ledger),
                                   STOREBOT_LEDGER_SECRET (the ledger's events secret),
                                   STOREBOT_LEDGER_APP_ID (registry slug the gateway requires as X-App-ID),
                                   STOREBOT_VENDOR (ASC vendor number),
                                   STOREBOT_API_BASE (default https://api.telegram.org)
  ~/.config/midgar/credentials.env ASC_KEY_ID, ASC_ISSUER_ID, ASC_PRIVATE_KEY_PATH

CLI:
  --selftest     validate the data layer (App Store Connect and the ledger) and exit
  --send TEXT    send one raw message and exit
  --photo PATH   with --send: send the image at PATH with TEXT as its caption
"""

import base64
import csv
import fcntl
import gzip
import hashlib
import io
import hashlib
import json
import os
import random
import re
import signal
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import requests
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives.asymmetric.utils import decode_dss_signature

ASC_SALES_URL = "https://api.appstoreconnect.apple.com/v1/salesReports"
HOME = Path.home()
CONFIG_FILE = HOME / ".config/storebot/secrets.env"
MIDGAR_ENV = HOME / ".config/midgar/credentials.env"
STATE_FILE = HOME / ".local/state/storebot/state.json"
LOG_DIR = HOME / ".local/state/storebot"

TG_MAX_LEN = 4000
TG_CAPTION_MAX = 1024
SALES_SEEN_SECONDS = 90 * 24 * 3600
SALES_SEEN_MAX = 5000
REVIEW_FP_SECONDS = 2 * 365 * 24 * 3600
REVIEW_FP_MAX = 20000
LEDGER_PAGE = 500
FEED_FILE = LOG_DIR / "feed.json"
FEED_ALIVE = LOG_DIR / "feed.alive"
FEED_MAX = 500
FEED_SEEN_SECONDS = 90 * 24 * 3600
FEED_SEEN_MAX = 5000
FEED_VERSION = 1
CHANGES_MAX = 500
CHANGE_MATCH_SECONDS = 3 * 24 * 3600
CHANGE_REVERT_SECONDS = 24 * 3600
CHANGE_GONE_SECONDS = 3 * 24 * 3600
CHANGE_EXACT_SECONDS = 6 * 3600

CURRENCY_SYMBOLS = {
    "USD": "$", "EUR": "€", "GBP": "£", "JPY": "¥", "CNY": "¥", "KRW": "₩",
    "SEK": "kr", "NOK": "kr", "DKK": "kr", "PLN": "zł", "CAD": "C$",
    "AUD": "A$", "NZD": "NZ$", "CHF": "Fr.", "CZK": "Kč", "BRL": "R$",
    "INR": "₹", "MXN": "MX$", "TRY": "₺", "HKD": "HK$", "SGD": "S$",
    "RUB": "₽", "ZAR": "R", "RON": "lei", "UAH": "₴", "MYR": "RM", "COP": "CO$",
}

MONEY_EVENT_TYPES = {"INITIAL_PURCHASE", "RENEWAL", "NON_RENEWING_PURCHASE"}

RATING_WORKERS = 8
RATING_STORE_SECONDS = 1000
RATING_STORES = {"mac": "desktopSoftware", "tv": "tvSoftware"}
STORE_PAGE_PLATFORMS = {"ios": "iphone", "mac": "mac", "tv": "tv"}
STORE_PAGE_STARS = re.compile(r'"totalNumberOfRatings":(\d+)[^{}]{0,80}"ratingCounts":\[([\d,]+)\]')
STORE_PAGE_AGENT = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/26.0 Safari/605.1.15"
STORE_PAGE_SEEDS = 10
VERSION_STORES = {"IOS": "ios", "MAC_OS": "mac", "TV_OS": "tv", "VISION_OS": "vision"}
VERSION_LIST_SECONDS = 1800
VERSION_READS_PER_POLL = 120
VERSION_READS_AT_ONCE = 8

TERRITORY_ALPHA2 = {
    "AFG": "af", "AGO": "ao", "AIA": "ai", "ALB": "al", "ARE": "ae",
    "ARG": "ar", "ARM": "am", "ATG": "ag", "AUS": "au", "AUT": "at",
    "AZE": "az", "BEL": "be", "BEN": "bj", "BFA": "bf", "BGR": "bg",
    "BHR": "bh", "BHS": "bs", "BIH": "ba", "BLR": "by", "BLZ": "bz",
    "BMU": "bm", "BOL": "bo", "BRA": "br", "BRB": "bb", "BRN": "bn",
    "BTN": "bt", "BWA": "bw", "CAN": "ca", "CHE": "ch", "CHL": "cl",
    "CHN": "cn", "CIV": "ci", "CMR": "cm", "COD": "cd", "COG": "cg",
    "COL": "co", "CPV": "cv", "CRI": "cr", "CYM": "ky", "CYP": "cy",
    "CZE": "cz", "DEU": "de", "DMA": "dm", "DNK": "dk", "DOM": "do",
    "DZA": "dz", "ECU": "ec", "EGY": "eg", "ESP": "es", "EST": "ee",
    "FIN": "fi", "FJI": "fj", "FRA": "fr", "FSM": "fm", "GAB": "ga",
    "GBR": "gb", "GEO": "ge", "GHA": "gh", "GMB": "gm", "GNB": "gw",
    "GRC": "gr", "GRD": "gd", "GTM": "gt", "GUY": "gy", "HKG": "hk",
    "HND": "hn", "HRV": "hr", "HUN": "hu", "IDN": "id", "IND": "in",
    "IRL": "ie", "IRQ": "iq", "ISL": "is", "ISR": "il", "ITA": "it",
    "JAM": "jm", "JOR": "jo", "JPN": "jp", "KAZ": "kz", "KEN": "ke",
    "KGZ": "kg", "KHM": "kh", "KNA": "kn", "KOR": "kr", "KWT": "kw",
    "LAO": "la", "LBN": "lb", "LBR": "lr", "LBY": "ly", "LCA": "lc",
    "LKA": "lk", "LTU": "lt", "LUX": "lu", "LVA": "lv", "MAC": "mo",
    "MAR": "ma", "MDA": "md", "MDG": "mg", "MDV": "mv", "MEX": "mx",
    "MKD": "mk", "MLI": "ml", "MLT": "mt", "MMR": "mm", "MNE": "me",
    "MNG": "mn", "MOZ": "mz", "MRT": "mr", "MSR": "ms", "MUS": "mu",
    "MWI": "mw", "MYS": "my", "NAM": "na", "NER": "ne", "NGA": "ng",
    "NIC": "ni", "NLD": "nl", "NOR": "no", "NPL": "np", "NRU": "nr",
    "NZL": "nz", "OMN": "om", "PAK": "pk", "PAN": "pa", "PER": "pe",
    "PHL": "ph", "PLW": "pw", "PNG": "pg", "POL": "pl", "PRT": "pt",
    "PRY": "py", "QAT": "qa", "ROU": "ro", "RUS": "ru", "RWA": "rw",
    "SAU": "sa", "SEN": "sn", "SGP": "sg", "SLB": "sb", "SLE": "sl",
    "SLV": "sv", "SRB": "rs", "STP": "st", "SUR": "sr", "SVK": "sk",
    "SVN": "si", "SWE": "se", "SWZ": "sz", "SYC": "sc", "TCA": "tc",
    "TCD": "td", "THA": "th", "TJK": "tj", "TKM": "tm", "TON": "to",
    "TTO": "tt", "TUN": "tn", "TUR": "tr", "TWN": "tw", "TZA": "tz",
    "UGA": "ug", "UKR": "ua", "URY": "uy", "USA": "us", "UZB": "uz",
    "VCT": "vc", "VEN": "ve", "VGB": "vg", "VNM": "vn", "VUT": "vu",
    "XKS": "xk", "YEM": "ye", "ZAF": "za", "ZMB": "zm", "ZWE": "zw",
}


def log(msg, level="INFO"):
    line = f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] [{level}] {msg}"
    print(line, file=sys.stderr if level in ("ERROR", "WARN") else sys.stdout, flush=True)
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    with (LOG_DIR / f"run-{datetime.now().strftime('%Y-%m-%d')}.log").open("a") as f:
        f.write(line + "\n")


def parse_env_file(path):
    """Parse a shell-style env file; tolerates `export`, quotes, inline
    comments and $VAR/$HOME references."""
    if not path.exists():
        return {}
    out = {}
    for raw in path.read_text().splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[len("export "):].strip()
        key, _, value = line.partition("=")
        key = key.strip()
        if not key:
            continue
        value = value.strip()
        if value[:1] in ('"', "'"):
            quote = value[0]
            end = value.find(quote, 1)
            value = value[1:end if end != -1 else None]
        else:
            value = re.split(r"\s+#", value, maxsplit=1)[0].strip()
        out[key] = os.path.expanduser(os.path.expandvars(value))
    return out


def load_config():
    cfg = {}
    cfg.update(parse_env_file(MIDGAR_ENV))
    cfg.update(parse_env_file(CONFIG_FILE))
    cfg.update({k: v for k, v in os.environ.items() if k.startswith("STOREBOT_") or k.startswith("ASC_")})
    cfg["STOREBOT_CHAT_IDS"] = [
        c.strip() for c in cfg.get("STOREBOT_CHAT_IDS", cfg.get("STOREBOT_CHAT_ID", "")).split(",")
        if c.strip()
    ]
    try:
        cfg["STOREBOT_DIGEST_HOUR"] = int(cfg.get("STOREBOT_DIGEST_HOUR", "9"))
    except ValueError:
        cfg["STOREBOT_DIGEST_HOUR"] = 9
    try:
        cfg["STOREBOT_SALES_SECONDS"] = int(cfg.get("STOREBOT_SALES_SECONDS", "1800"))
    except ValueError:
        cfg["STOREBOT_SALES_SECONDS"] = 1800
    try:
        cfg["STOREBOT_REVIEW_SECONDS"] = int(cfg.get("STOREBOT_REVIEW_SECONDS", "600"))
    except ValueError:
        cfg["STOREBOT_REVIEW_SECONDS"] = 600
    return cfg


def load_state():
    if STATE_FILE.exists():
        try:
            return json.loads(STATE_FILE.read_text())
        except (json.JSONDecodeError, OSError) as e:
            log(f"state.json unreadable, starting fresh: {e}", "WARN")
    return {}


_STATE_LOCK = threading.Lock()
_INSTANCE_LOCK = None


def save_state(state):
    with _STATE_LOCK:
        STATE_FILE.parent.mkdir(parents=True, exist_ok=True)
        tmp = STATE_FILE.with_suffix(".tmp")
        tmp.write_text(json.dumps(state, indent=1))
        tmp.replace(STATE_FILE)


def _b64(data):
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


class StoreBot:
    def __init__(self):
        self.cfg = load_config()
        self.token = self.cfg.get("STOREBOT_TOKEN", "")
        self.chat_ids = self.cfg["STOREBOT_CHAT_IDS"]
        self.api_base = self.cfg.get("STOREBOT_API_BASE", "https://api.telegram.org").rstrip("/")
        self.digest_hour = self.cfg["STOREBOT_DIGEST_HOUR"]
        self.sales_seconds = self.cfg["STOREBOT_SALES_SECONDS"]
        self.review_seconds = self.cfg["STOREBOT_REVIEW_SECONDS"]
        self.ledger_url = self.cfg.get("STOREBOT_LEDGER_URL", "").rstrip("/")
        self.ledger_secret = self.cfg.get("STOREBOT_LEDGER_SECRET", "")
        self.ledger_app_id = self.cfg.get("STOREBOT_LEDGER_APP_ID", "")
        self.vendor = self.cfg.get("STOREBOT_VENDOR", "")
        self.state = load_state()
        self.state.pop("digest_enabled", None)
        self.state.pop("alerts_enabled", None)
        self.started = time.time()
        self._jwt = ""
        self._jwt_exp = 0.0
        self._last_sales = 0.0
        self._last_review = 0.0
        self._products_cache = {}
        self._apps_cache = None
        self._last_coverage = 0.0
        self._last_store_sweep = {}
        self._versions_cache = {}
        self._version_reviews = {}
        self._version_reads = 0
        self._feed_entries = []
        self._feed_seen = {}
        self._feed_last_heartbeat = 0.0
        self._load_feed()

    def run(self):
        if "--selftest" in sys.argv:
            sys.exit(self.selftest())
        if not self.token:
            print("error: STOREBOT_TOKEN not set (see ~/.config/storebot/secrets.env)", file=sys.stderr)
            return 2
        if "--send" in sys.argv:
            text = sys.argv[sys.argv.index("--send") + 1]
            photo = sys.argv[sys.argv.index("--photo") + 1] if "--photo" in sys.argv[:-1] else ""
            if photo and os.path.isfile(photo):
                self.send_photo(photo, self._caption(text))
                if len(text) > TG_CAPTION_MAX:
                    self.send(text)
            else:
                self.send(text)
            print("sent")
            return 0
        if not self.acquire_lock():
            return 1
        self.run_forever()
        return 0

    def acquire_lock(self):
        global _INSTANCE_LOCK
        path = LOG_DIR / "storebot.lock"
        path.parent.mkdir(parents=True, exist_ok=True)
        handle = path.open("w")
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print("storebot is already running", file=sys.stderr)
            return False
        _INSTANCE_LOCK = handle
        return True

    # ---------------------------------------------------------------- telegram

    def tg_api(self, method, payload=None, timeout=60, retry=True):
        url = f"{self.api_base}/bot{self.token}/{method}"
        body = json.dumps(payload or {}).encode()
        last_err = None
        for attempt in range(5):
            try:
                req = urllib.request.Request(url, data=body, headers={"Content-Type": "application/json"})
                with urllib.request.urlopen(req, timeout=timeout) as resp:
                    data = json.loads(resp.read())
            except urllib.error.HTTPError as e:
                try:
                    data = json.loads(e.read())
                except (ValueError, OSError):
                    data = None
                retry_after = (data.get("parameters") or {}).get("retry_after") if isinstance(data, dict) else None
                if retry_after:
                    time.sleep(retry_after + 1)
                    continue
                last_err = e
                if retry and (data is None or e.code >= 500):
                    time.sleep(min(2 ** attempt, 30))
                    continue
                if isinstance(data, dict) and not data.get("ok"):
                    raise RuntimeError(f"telegram {method}: {data.get('description', 'unknown')}")
                raise RuntimeError(f"telegram {method}: http {e.code}")
            except (urllib.error.URLError, TimeoutError, OSError, ValueError) as e:
                last_err = e
                if retry:
                    time.sleep(min(2 ** attempt, 30))
                    continue
                raise RuntimeError(f"telegram {method}: {e}")
            if data.get("ok"):
                return data.get("result")
            retry_after = (data.get("parameters") or {}).get("retry_after")
            if retry_after:
                time.sleep(retry_after + 1)
                continue
            raise RuntimeError(f"telegram {method}: {data.get('description', 'unknown')}")
        raise RuntimeError(f"telegram {method} failed after retries: {last_err}")

    def send(self, text, silent=False, chat_id=None):
        chat_id = chat_id or self.chat_ids[0] if self.chat_ids else None
        if not chat_id:
            raise RuntimeError("no chat id configured")
        for chunk in self._chunks(text):
            self.tg_api("sendMessage", {"chat_id": chat_id, "text": chunk,
                                        "disable_notification": silent}, retry=False)

    def send_photo(self, path, caption, chat_id=None):
        chat_id = chat_id or (self.chat_ids[0] if self.chat_ids else None)
        if not chat_id:
            raise RuntimeError("no chat id configured")
        path = Path(path)
        content_type = "image/png" if path.suffix.lower() == ".png" else "image/jpeg"
        body, multipart_type = self._multipart_body(
            {"chat_id": chat_id, "caption": caption},
            "photo", path.name, content_type, path.read_bytes())
        req = urllib.request.Request(f"{self.api_base}/bot{self.token}/sendPhoto", data=body,
                                     headers={"Content-Type": multipart_type})
        try:
            with urllib.request.urlopen(req, timeout=60) as resp:
                data = json.loads(resp.read())
        except urllib.error.HTTPError as e:
            try:
                data = json.loads(e.read())
            except (ValueError, OSError):
                data = None
            if isinstance(data, dict) and not data.get("ok"):
                raise RuntimeError(f"telegram sendPhoto: {data.get('description', 'unknown')}")
            raise RuntimeError(f"telegram sendPhoto: http {e.code}")
        except (urllib.error.URLError, TimeoutError, OSError, ValueError) as e:
            raise RuntimeError(f"telegram sendPhoto: {e}")
        if not data.get("ok"):
            raise RuntimeError(f"telegram sendPhoto: {data.get('description', 'unknown')}")
        return data.get("result")

    @staticmethod
    def _multipart_body(fields, file_field, filename, content_type, data):
        boundary = uuid.uuid4().hex
        parts = []
        for name, value in fields.items():
            parts.append(f'--{boundary}\r\nContent-Disposition: form-data; name="{name}"\r\n\r\n'
                         .encode() + str(value).encode() + b"\r\n")
        safe_name = filename.replace('"', '\\"')
        parts.append(f'--{boundary}\r\nContent-Disposition: form-data; name="{file_field}"; '
                     f'filename="{safe_name}"\r\nContent-Type: {content_type}\r\n\r\n'.encode()
                     + data + b"\r\n")
        parts.append(f"--{boundary}--\r\n".encode())
        return b"".join(parts), f"multipart/form-data; boundary={boundary}"

    @staticmethod
    def _caption(text):
        if len(text) <= TG_CAPTION_MAX:
            return text
        head = text[:TG_CAPTION_MAX]
        cut = max((i for i, ch in enumerate(head) if ch.isspace()), default=0)
        return head[:cut].rstrip() or head

    @staticmethod
    def _chunks(text):
        if len(text) <= TG_MAX_LEN:
            return [text]
        parts, buf = [], []
        size = 0
        for line in text.splitlines(keepends=True):
            if size + len(line) > TG_MAX_LEN and buf:
                parts.append("".join(buf))
                buf, size = [], 0
            buf.append(line)
            size += len(line)
        if buf:
            parts.append("".join(buf))
        return parts

    # -------------------------------------------------------------------- asc

    def asc_jwt(self):
        if self._jwt and time.time() < self._jwt_exp - 300:
            return self._jwt
        key_id = self.cfg["ASC_KEY_ID"]
        issuer = self.cfg["ASC_ISSUER_ID"]
        pem = Path(self.cfg["ASC_PRIVATE_KEY_PATH"]).read_text()
        key = serialization.load_pem_private_key(pem.encode(), password=None)
        header = {"alg": "ES256", "kid": key_id, "typ": "JWT"}
        payload = {"iss": issuer, "iat": int(time.time()),
                   "exp": int(time.time()) + 1200, "aud": "appstoreconnect-v1"}
        signing_input = (_b64(json.dumps(header, separators=(",", ":")).encode()) + "."
                         + _b64(json.dumps(payload, separators=(",", ":")).encode()))
        der = key.sign(signing_input.encode(), ec.ECDSA(hashes.SHA256()))
        r, s = decode_dss_signature(der)
        self._jwt = signing_input + "." + _b64(r.to_bytes(32, "big") + s.to_bytes(32, "big"))
        self._jwt_exp = payload["exp"]
        return self._jwt

    def asc_get(self, path):
        r = requests.get("https://api.appstoreconnect.apple.com" + path, timeout=60,
                         headers={"Authorization": f"Bearer {self.asc_jwt()}"})
        r.raise_for_status()
        return r.json()

    def asc_sales(self, day, frequency="DAILY"):
        """Fetch one day's SALES/SUMMARY report as a list of row dicts, or None
        when Apple reports no sales (404) or the report is not generated yet."""
        params = {
            "filter[reportType]": "SALES",
            "filter[reportSubType]": "SUMMARY",
            "filter[frequency]": frequency,
            "filter[reportDate]": str(day),
            "filter[vendorNumber]": self.vendor,
        }
        r = requests.get(ASC_SALES_URL, params=params, timeout=60,
                         headers={"Authorization": f"Bearer {self.asc_jwt()}",
                                  "Accept": "application/a-gzip"})
        if r.status_code == 404:
            return None
        r.raise_for_status()
        rows = []
        for row in csv.DictReader(io.StringIO(gzip.decompress(r.content).decode("utf-8", "replace")),
                                  delimiter="\t"):
            rows.append(row)
        return rows

    # ------------------------------------------------------------------ texts

    APP_FIELDS = ("name,bundleId,sku,subscriptionStatusUrl,subscriptionStatusUrlVersion,"
                  "subscriptionStatusUrlForSandbox,subscriptionStatusUrlVersionForSandbox")

    def _ensure_apps(self):
        """Refresh the cached ASC apps list daily (shared by reviews + sales).

        The notification URLs are not in the default field set and have to be
        asked for by name, so a plain list silently reports every app as having
        none."""
        if self._apps_cache is None or time.time() - self._apps_cache["at"] > 86400:
            data = self.asc_get(f"/v1/apps?limit=200&fields[apps]={self.APP_FIELDS}")
            self._apps_cache = {"at": time.time(), "apps": data.get("data") or []}

    def _notifies_ledger(self, app):
        """True when an app's App Store Server Notification URL points at the
        Midgar ledger storebot drains, which is what makes its purchases arrive
        live."""
        attr = app.get("attributes") or {}
        url = attr.get("subscriptionStatusUrl") or ""
        return self._ledger_configured() and url.startswith(f"{self.ledger_url}/notifications/")

    def _ledger_configured(self):
        """True when the Midgar ledger's sale queue can be drained."""
        return bool(self.ledger_url and self.ledger_secret and self.ledger_app_id)

    def _is_live_covered(self, app_title):
        """True when an app's IAP rows already ping the moment they happen:
        its notifications reach the ledger, or the ledger has delivered one of
        its sales."""
        if app_title in self.state.get("asn_apps", {}):
            return True
        for app in (self._apps_cache or {}).get("apps") or []:
            if (app["attributes"].get("name") == app_title
                    and self._notifies_ledger(app)):
                return True
        return False

    def _asc_money_pings(self, rows, feed_entries=None, report_day=None,
                         backfill_at=None, backfilled=False, include_live=False):
        """Ping lines for every revenue row in a SALES report that the live
        ledger path cannot see: all paid-app downloads plus IAP/subscription
        rows of apps whose notifications do not reach the ledger. IAP rows are
        attributed to their app via Parent Identifier (the app's SKU)."""
        sku_map = {}
        for a in self._apps_cache["apps"]:
            attr = a["attributes"]
            for key in (attr.get("sku"), attr.get("bundleId")):
                if key:
                    sku_map[key] = attr.get("name", "?")
        pings = set()
        for row in rows:
            try:
                proceeds = float(row.get("Developer Proceeds") or 0)
            except ValueError:
                continue
            if proceeds <= 0:
                continue
            title = (row.get("Title") or "").strip()
            ptype = (row.get("Product Type Identifier") or "").strip()
            parent = (row.get("Parent Identifier") or "").strip()
            app_name = sku_map.get(parent) if parent else None
            is_iap = app_name is not None or ptype.startswith("IA")
            app_name = app_name or title
            if is_iap and not include_live and self._is_live_covered(app_name):
                continue
            label = f"{app_name} · {title}" if is_iap and title != app_name else app_name
            flag = self._flag(row.get("Country Code"))
            cur = (row.get("Currency of Proceeds") or "").strip() or "$"
            line = f"📦 {label}: +{proceeds:,.2f} {cur}" + (f" {flag}" if flag else "")
            pings.add(line)
            if feed_entries is not None:
                feed_entries.append(self._feed_appstore(
                    row, app_name, label, proceeds, cur, flag, report_day or "?",
                    at_ms=backfill_at, backfilled=backfilled))
        return sorted(pings)

    def _status_text(self):
        up = time.time() - self.started
        return "\n".join([
            f"🟢 storebot up {int(up // 3600)}h{int(up % 3600 // 60):02d}m · collecting for Libra",
            f"Ledger sales every {self.sales_seconds}s · reviews {self.review_seconds}s · App Store check daily {self.digest_hour:02d}:00",
            f"Ledger: {'connected' if self._ledger_configured() else 'NOT CONFIGURED'} · apps proven live: {len(self.state.get('asn_apps', {}))}",
        ])

    # ----------------------------------------------------------------- sales

    @staticmethod
    def _flag(country):
        code = (country or "").strip().upper()
        if len(code) == 3 and code.isalpha():
            code = ((TERRITORY_ALPHA2.get(code) or code[:2]).upper())
        if len(code) != 2 or not code.isalpha():
            return ""
        return "".join(chr(0x1F1E6 + ord(c) - ord("A")) for c in code)

    @staticmethod
    def _money(amount, currency):
        code = (currency or "USD").upper()
        symbol = CURRENCY_SYMBOLS.get(code)
        if symbol:
            return f"+{symbol}{amount:,.2f}"
        return f"+{code} {amount:,.2f}"

    def _products(self, project):
        """{product id -> display name} for an App Store app, from its in-app
        purchases and subscriptions in App Store Connect, cached 24h."""
        app_id = project.get("app_id")
        if not app_id:
            return {}
        entry = self._products_cache.get(app_id)
        if entry and time.time() - entry["at"] < 86400:
            return entry["map"]
        names = {}
        try:
            for item in (self.asc_get(f"/v1/apps/{app_id}/inAppPurchasesV2?limit=200")
                         .get("data") or []):
                attr = item.get("attributes") or {}
                if attr.get("productId") and attr.get("name"):
                    names[attr["productId"]] = attr["name"]
                    names[attr["productId"].lower()] = attr["name"]
            for group in (self.asc_get(f"/v1/apps/{app_id}/subscriptionGroups?limit=200")
                          .get("data") or []):
                subs = self.asc_get(f"/v1/subscriptionGroups/{group['id']}"
                                    f"/subscriptions?limit=200")
                for sub in subs.get("data") or []:
                    attr = sub.get("attributes") or {}
                    if attr.get("productId") and attr.get("name"):
                        names[attr["productId"]] = attr["name"]
                        names[attr["productId"].lower()] = attr["name"]
        except requests.RequestException as e:
            log(f"asc products {app_id}: {e}", "WARN")
            return names
        self._products_cache[app_id] = {"at": time.time(), "map": names}
        return names

    def _apple_project(self, bundle_id):
        """The App Store app behind a bundle id from the ledger's sale events.
        Seeing one at all proves the app's notification URL is live, which is
        recorded so the daily sweep stops reporting the same sale a day later."""
        try:
            self._ensure_apps()
        except requests.RequestException as e:
            log(f"apps list: {e}", "WARN")
            return None
        for app in self._apps_cache["apps"]:
            attr = app["attributes"]
            if attr.get("bundleId") != bundle_id:
                continue
            name = attr.get("name", bundle_id)
            live = self.state.setdefault("asn_apps", {})
            if name not in live:
                live[name] = time.time()
                save_state(self.state)
            return {"name": name, "app_id": app["id"]}
        log(f"apple event for unknown bundle {bundle_id!r}", "WARN")
        return None

    def _feed_appstore(self, row, app_name, label, proceeds, currency, flag, report_day,
                       at_ms=None, backfilled=False):
        now = int(time.time() * 1000)
        row_key = "|".join(str(row.get(key) or "") for key in (
            "Order Number", "Order #", "SKU", "Parent Identifier", "Title",
            "Country Code", "Quantity", "Developer Proceeds", "Currency of Proceeds",
        ))
        digest = hashlib.sha1((report_day + "|" + row_key).encode()).hexdigest()[:16]
        return {
            "id": f"sale:appstore:{report_day}:{digest}",
            "kind": "purchase",
            "at": int(at_ms if at_ms is not None else now),
            "received_at": now,
            "app": app_name,
            "project": app_name,
            "project_id": "",
            "app_id": "",
            "country": self._feed_country(row.get("Country Code")),
            "source": "app_store_sales",
            "text": self._feed_one_line(
                f"📦 {label}: +{proceeds:,.2f} {currency}" + (f" {flag}" if flag else "")
            ),
            "backfilled": bool(backfilled),
            "purchase": {
                "amount": float(proceeds),
                "currency": str(currency or "").strip(),
                "product": self._feed_one_line(row.get("Title"), 120),
                "product_id": str(row.get("SKU") or ""),
                "event": "purchase",
                "environment": "production",
                "first_ever": False,
                "first_today": False,
                "estimated": False,
                "transaction_id": "",
            },
        }

    def _load_feed(self):
        self._feed_entries = []
        self._feed_seen = self.state.setdefault("feed_seen", {})
        try:
            data = json.loads(FEED_FILE.read_text())
            if int(data.get("version") or 0) > FEED_VERSION:
                log(f"feed version {data.get('version')} is newer; not loading", "WARN")
                return
            entries = [entry for entry in (data.get("entries") or [])
                       if isinstance(entry, dict) and entry.get("id")]
            entries.sort(key=lambda entry: (int(entry.get("at") or 0),
                                             int(entry.get("received_at") or 0),
                                             str(entry.get("id"))),
                         reverse=True)
            seen = set()
            for entry in entries:
                key = str(entry["id"])
                if key in seen:
                    continue
                seen.add(key)
                self._feed_entries.append(entry)
                self._feed_seen[key] = max(
                    float(self._feed_seen.get(key) or 0),
                    float(entry.get("received_at") or 0) / 1000,
                )
            self._feed_entries = self._feed_entries[:FEED_MAX]
        except FileNotFoundError:
            pass
        except (OSError, ValueError, TypeError) as e:
            log(f"feed read: {e}", "WARN")

    @staticmethod
    def _feed_clean(value, limit=2000):
        text = str(value or "")
        text = "".join(ch if ch == "\n" or ch.isprintable() else " " for ch in text)
        text = text.replace("\r", "\n")
        return text[:limit]

    @staticmethod
    def _feed_one_line(value, limit=2000):
        return re.sub(r"\s+", " ", StoreBot._feed_clean(value, limit)).strip()

    @staticmethod
    def _feed_country(value):
        code = (value or "").strip().upper()
        if len(code) == 3:
            code = TERRITORY_ALPHA2.get(code, code[:2])
        return code[:2].upper()

    @staticmethod
    def _feed_iso_ms(value):
        if not value:
            return int(time.time() * 1000)
        try:
            return int(datetime.fromisoformat(str(value).replace("Z", "+00:00")).timestamp() * 1000)
        except (ValueError, TypeError):
            return int(time.time() * 1000)

    def _feed_write(self):
        payload = {
            "version": FEED_VERSION,
            "written_at": int(time.time() * 1000),
            "entries": self._feed_entries[:FEED_MAX],
            "ratings": self._ratings_summary(),
            "changes": list(self.state.get("rating_changes") or []),
            "unwired": list(self.state.get("coverage_unwired") or []),
        }
        try:
            FEED_FILE.parent.mkdir(parents=True, exist_ok=True)
            tmp = FEED_FILE.with_name(FEED_FILE.name + ".tmp")
            tmp.write_text(json.dumps(payload, ensure_ascii=False, separators=(",", ":")))
            os.chmod(tmp, 0o600)
            tmp.replace(FEED_FILE)
            self._feed_ratings_written = True
        except OSError as e:
            log(f"feed write: {e}", "ERROR")

    def _plain_store(self, app_id):
        """The platform an app's plain lookup answers for: the iPhone and iPad's
        store, or the Mac's for an app that is only there."""
        return (self.state.get("rating_stores") or {}).get(str(app_id), "ios")

    def _rating_key(self, app_id, store=None):
        """The key an app's ratings on one platform's App Store are kept under.
        The Mac and Apple TV stores count apart from the store the plain lookup
        answers for, which keeps the bare App Store id."""
        apart = store in RATING_STORES and store != self._plain_store(app_id)
        return f"{app_id}:{store}" if apart else str(app_id)

    def _rating_place(self, key):
        """The App Store id and the platform behind a rating key."""
        app_id, _, store = str(key).partition(":")
        return app_id, store or self._plain_store(app_id)

    @staticmethod
    def _rating_total(rows):
        """Storefront rows (country, ratings, average) as one rating: how many,
        their weighted average and every storefront, the most rated first."""
        merged = {}
        for country, n, avg in rows:
            count, stars = merged.get(country, (0, 0.0))
            merged[country] = (count + n, stars + n * avg)
        total = sum(n for n, _ in merged.values())
        ranked = sorted(merged.items(), key=lambda row: (-row[1][0], row[0]))
        return {
            "count": total,
            "average": round(sum(stars for _, stars in merged.values()) / total, 2),
            "countries": [
                {"country": country, "count": n, "average": round(stars / n, 2)}
                for country, (n, stars) in ranked
            ],
        }

    def _ratings_summary(self):
        """Every app's App Store star rating as the public lookup last read it,
        keyed by App Store id: the ratings of every storefront and platform
        together and, under `platforms`, each platform's own (the iPhone and the
        iPad share one, `ios`), for the pages of Libra."""
        counts = self.state.get("rating_counts") or {}
        avgs = self.state.get("rating_avgs") or {}
        apps = {}
        for key, territories in counts.items():
            rows = [
                (self._feed_country(country), int(n), float((avgs.get(key) or {}).get(country) or 0))
                for country, n in (territories or {}).items() if int(n or 0) > 0
            ]
            if rows:
                app_id, store = self._rating_place(key)
                apps.setdefault(app_id, []).append((store, rows))
        return {
            app_id: {
                **self._rating_total([row for _, rows in stores for row in rows]),
                "platforms": [
                    {"platform": store, **self._rating_total(rows)}
                    for store, rows in sorted(stores, key=lambda entry: (-sum(n for _, n, _ in entry[1]), entry[0]))
                ],
            }
            for app_id, stores in apps.items()
        }

    def _feed_alive_write(self):
        try:
            ALIVE_TMP = FEED_ALIVE.with_name(FEED_ALIVE.name + ".tmp")
            ALIVE_TMP.write_text(str(int(time.time() * 1000)))
            ALIVE_TMP.replace(FEED_ALIVE)
            self._feed_last_heartbeat = time.time()
        except OSError as e:
            log(f"feed heartbeat: {e}", "WARN")

    def _feed_heartbeat(self, force=False):
        if force or time.time() - self._feed_last_heartbeat >= 60:
            self._feed_alive_write()

    def _feed_prune_seen(self):
        cutoff = time.time() - FEED_SEEN_SECONDS
        for key, stamp in list(self._feed_seen.items()):
            if float(stamp or 0) < cutoff:
                self._feed_seen.pop(key, None)
        if len(self._feed_seen) > FEED_SEEN_MAX:
            excess = len(self._feed_seen) - FEED_SEEN_MAX
            for key, _ in sorted(self._feed_seen.items(), key=lambda item: item[1])[:excess]:
                self._feed_seen.pop(key, None)

    def _feed_emit(self, entries):
        if not entries:
            return
        now = time.time()
        fresh = []
        for entry in entries:
            key = str(entry.get("id") or "")
            if not key or key in self._feed_seen:
                continue
            self._feed_seen[key] = now
            fresh.append(entry)
        if not fresh:
            return
        self._feed_entries = sorted(fresh + self._feed_entries,
                                    key=lambda entry: (int(entry.get("at") or 0),
                                                       int(entry.get("received_at") or 0),
                                                       str(entry.get("id"))),
                                    reverse=True)[:FEED_MAX]
        self._feed_prune_seen()
        self._feed_write()

    @staticmethod
    def _feed_purchase_event(event):
        kind = event.get("type") or ""
        if kind == "RENEWAL":
            return "trial_conversion" if event.get("is_trial_conversion") else "renewal"
        if kind == "NON_RENEWING_PURCHASE":
            return "purchase"
        return "new"

    def _feed_purchase(self, project, event, line, event_id, source,
                       first_ever=False, first_today=False):
        now = int(time.time() * 1000)
        event_time = int(event.get("event_timestamp_ms") or event.get("purchased_at_ms") or now)
        products = self._products(project)
        product_id = str(event.get("product_id") or "")
        product = products.get(product_id) or products.get(product_id.lower()) or ""
        key = self._sale_key(event, event_id)
        return {
            "id": f"sale:{key}",
            "kind": "purchase",
            "at": event_time,
            "received_at": now,
            "app": project.get("name") or "?",
            "project": project.get("name") or "?",
            "project_id": project.get("project_id") or "",
            "app_id": str(project.get("app_id") or ""),
            "country": self._feed_country(event.get("country_code")),
            "source": source,
            "text": self._feed_one_line(line),
            "backfilled": False,
            "purchase": {
                "amount": float(event.get("price_in_purchased_currency") or event.get("price") or 0),
                "currency": str(event.get("currency") or ""),
                "product": self._feed_one_line(product, 120),
                "product_id": product_id,
                "event": self._feed_purchase_event(event),
                "environment": str(event.get("environment") or "").lower(),
                "first_ever": bool(first_ever),
                "first_today": bool(first_today),
                "estimated": False,
                "transaction_id": str(event.get("transaction_id") or ""),
            },
        }

    def _change_note(self, change):
        """Keeps one changed rating for the feed, the newest first, in place of
        what was known under its id."""
        kept = [old for old in self.state.get("rating_changes") or [] if old["id"] != change["id"]]
        self.state["rating_changes"] = sorted(
            [change] + kept, key=lambda row: (-row["at"], row["id"]))[:CHANGES_MAX]

    def _change_drop(self, change_id):
        self.state["rating_changes"] = [
            old for old in self.state.get("rating_changes") or [] if old["id"] != change_id]

    def _change_of_review(self, app_id, store, name, country, review_id, was, stars, exact, replaced=None):
        """Notes that a written review's stars went from `was` to `stars`. A
        review changed before, under this id or the one it `replaced`, keeps the
        stars it began with, and one back at those is no longer a change."""
        change_id = f"change:{review_id}"
        for old in list(self.state.get("rating_changes") or []):
            if old["id"] in (change_id, f"change:{replaced}"):
                was = old["from"]
                exact = exact and old["exact"]
                self._change_drop(old["id"])
        if was == stars:
            return
        self._change_note({
            "id": change_id,
            "kind": "review",
            "review": f"review:{review_id}",
            "at": int(time.time() * 1000),
            "exact": bool(exact),
            "app": name,
            "app_id": str(app_id),
            "platform": store or "",
            "country": self._feed_country(country),
            "from": was,
            "to": stars,
            "by": stars - was,
        })

    def _change_unwritten(self, key, country, fits):
        """The newest change of a rating without words in one storefront that
        `fits`, noted within CHANGE_MATCH_SECONDS, or None."""
        app_id, store = self._rating_place(key)
        since = (time.time() - CHANGE_MATCH_SECONDS) * 1000
        for change in self.state.get("rating_changes") or []:
            if (change["kind"] == "rating" and change["app_id"] == app_id and change["platform"] == store
                    and change["country"] == self._feed_country(country) and change["at"] >= since and fits(change)):
                return change
        return None

    def _change_told(self, key, country, by):
        """Tells the storefront counts that a written review moved by `by`
        stars, so the same move seen in the average is not a second change: one
        already noted is dropped, one still to come is expected."""
        same = self._change_unwritten(key, country, lambda change: change["by"] == by)
        if same:
            self._change_drop(same["id"])
            return
        watch = self.state.setdefault("rating_moves", {}).setdefault(key, {}).setdefault(country, {})
        told = watch.get("told") or {"by": 0}
        watch["told"] = {"by": told["by"] + by, "at": time.time()}

    def _follow_edits(self, app_id, name, reviews):
        """Brings each review in the feed up to what its author has made of it.
        Apple keeps a review's id and date when its author edits it, so only the
        stars and words tell, and other stars are noted as a change."""
        read = self.state.setdefault("reviews_read", {})
        now = time.time()
        exact = now - float(read.get(app_id) or 0) <= CHANGE_EXACT_SECONDS
        read[app_id] = now
        live = {f"review:{review.get('id')}": review.get("attributes") or {} for review in reviews}
        changed = False
        for entry in self._feed_entries:
            attrs = live.get(str(entry.get("id")))
            review = entry.get("review")
            if attrs is None or not isinstance(review, dict):
                continue
            words = {
                "stars": int(attrs.get("rating") or 1),
                "title": self._feed_one_line(attrs.get("title"), 200),
                "body": self._feed_clean(attrs.get("body"), 2000),
            }
            if all(review.get(field) == value for field, value in words.items()):
                continue
            was = int(review.get("stars") or 0)
            review.update(words)
            entry["text"] = self._feed_one_line(self._review_line(name, attrs))
            changed = True
            if not was or was == words["stars"]:
                continue
            store = entry.get("platform") or self._plain_store(app_id)
            country = str(entry.get("country") or "").lower()
            self._change_of_review(app_id, entry.get("platform"), name, country,
                                   str(entry["id"]).partition(":")[2], was, words["stars"], exact)
            self._change_told(self._rating_key(app_id, store), country, words["stars"] - was)
            log(f"review changed: {name} {country} {was}→{words['stars']}")
        if changed:
            self._feed_write()
        return changed

    def _review_replaced(self, app_id, store, attrs, reviews):
        """The feed's entry for the review this one was written in place of: by
        the same author in the same storefront, and gone from App Store Connect."""
        if len(reviews) >= 200:
            return None
        live = {f"review:{review.get('id')}" for review in reviews}
        author = self._feed_one_line(attrs.get("reviewerNickname"), 80)
        country = self._feed_country(attrs.get("territory"))
        for entry in self._feed_entries:
            review = entry.get("review")
            if (author and isinstance(review, dict) and entry.get("id") not in live
                    and entry.get("app_id") == str(app_id) and entry.get("country") == country
                    and review.get("author") == author
                    and (store is None or entry.get("platform") in (None, "", store))):
                return entry
        return None

    def _review_moved(self, app_id, store, name, attrs, review_id, reviews):
        """True when a new written review is no new rating but another one
        changed: a review its author wrote again, or a rating without words that
        moved to these stars in the counts before the words arrived."""
        stars = int(attrs.get("rating") or 1)
        country = self._feed_country(attrs.get("territory")).lower()
        key = self._rating_key(app_id, store)
        old = self._review_replaced(app_id, store, attrs, reviews)
        if old:
            was = int(old["review"].get("stars") or stars)
            self._feed_entries.remove(old)
            self._change_of_review(app_id, store, name, country, review_id, was, stars, True,
                                   replaced=str(old["id"]).partition(":")[2])
            if was != stars:
                self._change_told(key, country, stars - was)
            return True
        moved = self._change_unwritten(
            key, country,
            lambda change: change["to"] == stars or (change["to"] is None and 1 <= stars - change["by"] <= 5))
        if not moved:
            return False
        self._change_drop(moved["id"])
        self._change_of_review(app_id, store, name, country, review_id, stars - moved["by"], stars, moved["exact"])
        return True

    @staticmethod
    def _stars_moved(count, total, by):
        """What one of `count` ratings that add up to `total` went from and to
        when the sum moved by `by`, or (None, None) when more than one answer
        fits the others being one to five stars each."""
        others = count - 1
        fits = [
            was for was in range(1, 6)
            if 1 <= was + by <= 5 and others <= round(total) - was <= 5 * others
        ]
        return (fits[0], fits[0] + by) if len(fits) == 1 else (None, None)

    def _follow_stars(self, key, name, country, n, avg, hold_seconds):
        """Watches one storefront's star sum while its count stands still, which
        is how a rating without words that was changed shows. A sum counts as
        moved once it has read the same for `hold_seconds`, or for
        CHANGE_REVERT_SECONDS when it is the one just left, which a stale cache
        serves too. A count that was gone for long and returns is someone else's
        rating. True when there is something to save."""
        high = self.state["rating_highs"][key][country]
        count, accepted, provisional = high
        if provisional or not count:
            return False
        watch = self.state.setdefault("rating_moves", {}).setdefault(key, {}).setdefault(country, {})
        now = time.time()
        total = avg * n
        if n < count:
            for field in ("sum", "since"):
                watch.pop(field, None)
            fresh = "gone" not in watch
            watch.setdefault("gone", now)
            return fresh
        gone = watch.pop("gone", None)
        before = watch.get("before") or {}

        def needed(moved):
            back = before and now - before["at"] < 7 * 24 * 3600 and not round(before["sum"] - moved)
            return CHANGE_REVERT_SECONDS if back else hold_seconds

        if n > count:
            moved = watch.get("sum")
            if moved is not None and needed(moved) == hold_seconds:
                self._accept_stars(key, name, country, moved, watch)
            for field in ("sum", "since"):
                watch.pop(field, None)
            watch["steady"] = now
            return True
        if not round(total - accepted):
            for field in ("sum", "since"):
                watch.pop(field, None)
            watch["steady"] = now
            return False
        if gone and now - gone > CHANGE_GONE_SECONDS:
            high[1] = total
            watch["steady"] = now
            return True
        if "sum" not in watch or round(watch["sum"] - total):
            watch.update(sum=total, since=now)
            self._accept_when_sure(key, name, country, total, watch, needed(total), hold_seconds)
            return True
        return self._accept_when_sure(key, name, country, total, watch, needed(total), hold_seconds)

    def _accept_when_sure(self, key, name, country, total, watch, wait, hold_seconds):
        """Accepts a moved star sum once it has held for `wait`, or at once when
        the app's own page shows it too and it is not the sum just left."""
        held = time.time() - watch["since"] >= wait
        if not held and wait != hold_seconds:
            return False
        stars, before = self._stars_now(key, country, self.state["rating_highs"][key][country][0], total)
        if not held and not stars:
            return False
        self._accept_stars(key, name, country, total, watch, self._stars_swapped(stars, before))
        return True

    def _accept_stars(self, key, name, country, total, watch, swapped=(None, None)):
        """Takes a storefront's moved star sum as read and notes the change,
        unless a written review accounts for it. `swapped` is what the app's page
        says it went from and to, when it does."""
        now = time.time()
        high = self.state["rating_highs"][key][country]
        count, accepted, _ = high
        since = watch.pop("since", now)
        exact = since - float(watch.get("steady") or 0) <= CHANGE_EXACT_SECONDS
        watch.pop("sum", None)
        watch.update(before={"sum": accepted, "at": now}, steady=now)
        high[1] = total
        told = watch.pop("told", None)
        if told and now - told["at"] < CHANGE_MATCH_SECONDS:
            accepted += told["by"]
        by = round(total - accepted)
        if not by or self._credit_written(key, name, country, by, exact):
            return
        was, stars = swapped if None not in swapped and swapped[1] - swapped[0] == by else (
            self._stars_moved(count, accepted, by))
        app_id, store = self._rating_place(key)
        self._change_note({
            "id": f"change:{key}:{country}:{int(since)}",
            "kind": "rating",
            "at": int(since * 1000),
            "exact": exact,
            "app": name,
            "app_id": app_id,
            "platform": store,
            "country": self._feed_country(country),
            "from": was,
            "to": stars,
            "by": by,
            "count": count,
            "average_before": round(accepted / count, 2),
            "average": round(total / count, 2),
        })
        log(f"rating changed: {name} {country} by {by:+d}, average {accepted / count:.2f}→{total / count:.2f}")

    def _credit_written(self, key, name, country, by, exact):
        """True when the move came with words: a written review still waiting to
        be counted, from someone who had already left stars, which moves the sum
        and never the count. It is noted as that review's change."""
        app_id, store = self._rating_place(key)
        territory = {alpha: code for code, alpha in TERRITORY_ALPHA2.items()}.get(country, "")
        banks = self.state.get("review_pending") or {}
        banked = (banks.get(key) or {}).get(territory)
        if not banked:
            return False
        since = (time.time() - CHANGE_MATCH_SECONDS) * 1000
        for entry in self._feed_entries:
            review = entry.get("review")
            if (not isinstance(review, dict) or entry.get("app_id") != app_id
                    or entry.get("country") != self._feed_country(country)
                    or entry.get("platform") not in (None, "", store)
                    or int(entry.get("received_at") or 0) < since):
                continue
            stars = int(review.get("stars") or 0)
            if not 1 <= stars - by <= 5:
                continue
            left = [banked[0] - 1, max(0, banked[1] - stars), *banked[2:]]
            if left[0] > 0:
                banks[key][territory] = left
            else:
                banks[key].pop(territory)
                if not banks[key]:
                    banks.pop(key)
            self._change_of_review(app_id, store, name, country,
                                   str(entry["id"]).partition(":")[2], stars - by, stars, exact)
            return True
        return False

    @staticmethod
    def _answered(review):
        """True when the developer has replied to a review in App Store
        Connect (published or still pending)."""
        return bool(((review.get("relationships") or {}).get("response") or {}).get("data"))

    def _feed_mark_answered(self, reviews):
        """Carries each listed review's reply state into its feed entry, so a
        reader such as Libra stops asking for attention once it is answered."""
        state = {f"review:{review.get('id')}": self._answered(review) for review in reviews}
        changed = False
        for entry in self._feed_entries:
            answered = state.get(str(entry.get("id")))
            review = entry.get("review")
            if answered is None or not isinstance(review, dict):
                continue
            if bool(review.get("answered")) != answered:
                review["answered"] = answered
                changed = True
        if changed:
            self._feed_write()

    def _feed_review(self, app_id, review_id, name, attrs, line, backfilled=False, answered=False, store=None):
        now = int(time.time() * 1000)
        entry = {
            "id": f"review:{review_id}",
            "kind": "review",
            "at": self._feed_iso_ms(attrs.get("createdDate")),
            "received_at": now,
            "app": name,
            "project": name,
            "project_id": "",
            "app_id": str(app_id),
            "country": self._feed_country(attrs.get("territory")),
            "source": "asc_reviews",
            "text": self._feed_one_line(line),
            "backfilled": bool(backfilled),
            "review": {
                "stars": int(attrs.get("rating") or 1),
                "title": self._feed_one_line(attrs.get("title"), 200),
                "body": self._feed_clean(attrs.get("body"), 2000),
                "author": self._feed_one_line(attrs.get("reviewerNickname"), 80),
                "answered": bool(answered),
            },
        }
        if store is not None:
            entry["platform"] = store
        return entry

    def _feed_rating(self, key, name, country, hold, line):
        now = int(time.time() * 1000)
        app_id, store = self._rating_place(key)
        return {
            "id": f"rating:{key}:{country}:{hold.get('n')}",
            "kind": "rating",
            "at": int(float(hold.get("seen_at") or time.time()) * 1000),
            "received_at": now,
            "app": name,
            "project": name,
            "project_id": "",
            "app_id": app_id,
            "platform": store,
            "country": self._feed_country(country),
            "source": "itunes",
            "text": self._feed_one_line(line),
            "backfilled": False,
            "rating": {
                "stars": hold.get("star_guess"),
                "count": int(hold.get("stars") or 0),
                "average": float(hold.get("avg") or 0),
            },
        }

    def _feed_rating_history(self, app_id, name, total, average):
        now = int(time.time() * 1000)
        return {
            "id": f"rating-history:{app_id}",
            "kind": "rating",
            "at": 0,
            "received_at": now,
            "app": name,
            "project": name,
            "project_id": "",
            "app_id": str(app_id),
            "country": "",
            "source": "itunes_history",
            "text": self._feed_one_line(
                f"{name} — all-time ratings: {total} · average {average:.1f}"),
            "backfilled": True,
            "rating": {
                "stars": None,
                "count": int(total),
                "average": float(average),
                "summary": True,
            },
        }

    @staticmethod
    def _sale_key(event, event_id):
        """The dedup key of a sale: its App Store transaction id, which ledger
        events carry as their own `id` (and older events as `transaction_id`)."""
        txn = str(event.get("transaction_id") or "").strip()
        if not txn and event.get("store") == "app_store":
            txn = str(event.get("id") or "").strip()
        return f"txn:{txn}" if txn else f"event:{event_id}"

    def _claim_sale(self, key, now):
        seen = self.state.setdefault("sales_seen", {})
        if key in seen:
            return False
        seen[key] = now
        cutoff = now - SALES_SEEN_SECONDS
        for old_key, stamp in list(seen.items()):
            if stamp < cutoff:
                seen.pop(old_key, None)
        if len(seen) > SALES_SEEN_MAX:
            excess = len(seen) - SALES_SEEN_MAX
            for old_key, _ in sorted(seen.items(), key=lambda item: item[1])[:excess]:
                seen.pop(old_key, None)
        return True

    @staticmethod
    def _is_money_event(event):
        if event.get("type") not in MONEY_EVENT_TYPES:
            return False
        if (event.get("environment") or "").upper() != "PRODUCTION":
            return False
        price = event.get("price_in_purchased_currency") or event.get("price") or 0
        return price > 0

    @staticmethod
    def _sold_key(name):
        """A stable key for one app across its store names: the part before the
        first separator (":", " — ", " – ", " - ", " | "), letters and digits only,
        lowercased, so "Flaccy – Lossless FLAC Player" and "Flaccy: FLAC Music
        Player" are one app, as rc-tui's moments key them."""
        cut = len(name or "")
        for separator in (":", " — ", " – ", " - ", " | "):
            index = (name or "").find(separator)
            if index >= 0:
                cut = min(cut, index)
        short = (name or "")[:cut].strip() or (name or "").strip()
        return "".join(ch for ch in short.lower() if ch.isalnum())

    def _has_sold(self, name):
        """True when the app behind this store name has sold before."""
        return bool((self.state.get("ever_sold") or {}).get(self._sold_key(name)))

    def _mark_sold(self, name):
        self.state.setdefault("ever_sold", {})[self._sold_key(name)] = True

    def _seed_sold_apps(self):
        """Once, rebuild which apps have ever sold from Apple's own SALES
        reports (yearly back to the first app, then monthly and daily for this
        year), keyed by short app name, so a ledger sale is never called a
        first-ever one for an app that sold before. Old keys are converted. A
        report that fails leaves the seed to be retried at the next start."""
        if self.state.get("sold_seeded") == 2:
            return
        ever = self.state.setdefault("ever_sold", {})
        for name in list(ever):
            if ever.pop(name):
                ever[self._sold_key(name)] = True
        try:
            self._ensure_apps()
        except requests.RequestException as e:
            log(f"sold seed: apps list: {e}", "WARN")
            return
        today = date.today()
        periods = [("YEARLY", str(year)) for year in range(2019, today.year)]
        periods += [("MONTHLY", f"{today.year}-{month:02d}") for month in range(1, today.month)]
        periods += [("DAILY", (today.replace(day=1) + timedelta(days=d)).isoformat())
                    for d in range(today.day - 1)]
        complete = True
        for frequency, period in periods:
            try:
                rows = self.asc_sales(period, frequency)
            except requests.RequestException as e:
                log(f"sold seed: {frequency} {period}: {e}", "WARN")
                complete = False
                continue
            for name in self._sold_app_names(rows or []):
                self._mark_sold(name)
        if complete:
            self.state["sold_seeded"] = 2
        save_state(self.state)
        log(f"sold seed: {len(ever)} apps have sold" + ("" if complete else " (incomplete, retried next start)"))

    def _sold_app_names(self, rows):
        """The app names of every row in a SALES report that earned money."""
        sku_map = {}
        for a in self._apps_cache["apps"]:
            attr = a["attributes"]
            for key in (attr.get("sku"), attr.get("bundleId")):
                if key:
                    sku_map[key] = attr.get("name", "?")
        names = set()
        for row in rows:
            try:
                if float(row.get("Developer Proceeds") or 0) <= 0:
                    continue
            except ValueError:
                continue
            parent = (row.get("Parent Identifier") or "").strip()
            name = sku_map.get(parent) if parent else sku_map.get((row.get("SKU") or "").strip())
            names.add(name or (row.get("Title") or "").strip())
        return {name for name in names if name}

    def _sale_line(self, project, event):
        ev_type = event.get("type") or ""
        if ev_type not in MONEY_EVENT_TYPES:
            return None
        if (event.get("environment") or "").upper() != "PRODUCTION":
            return None
        price = event.get("price_in_purchased_currency") or event.get("price") or 0
        if price <= 0:
            return None
        if ev_type == "RENEWAL" and event.get("is_trial_conversion"):
            tag = "🌱"
        elif ev_type == "RENEWAL":
            tag = "🔁"
        else:
            tag = "🆕"
        if not self._has_sold(project["name"]):
            self._mark_sold(project["name"])
            tag += " 🐣 first-ever"
        days = self.state.setdefault("sale_days", {})
        day = datetime.fromtimestamp((event.get("event_timestamp_ms") or 0) / 1000,
                                     tz=timezone.utc).date().isoformat()
        if days.get(project["name"]) != day:
            days[project["name"]] = day
            tag += " 🌅 1st today"
        products = self._products(project)
        pid = event.get("product_id") or ""
        product = products.get(pid) or products.get(pid.lower(), "")
        label = project["name"]
        if product and project["name"].lower() in product.lower():
            label = product[:40]
        elif product:
            label = f"{project['name']} · {product[:28]}"
        flag = self._flag(event.get("country_code"))
        return f"{tag} {flag} {label}: {self._money(price, event.get('currency'))}".strip()

    def _ledger_headers(self):
        return {"X-Hook-Secret": self.ledger_secret, "X-App-ID": self.ledger_app_id}

    def _tick_sales(self):
        """Write the new sales in the ledger's queue into the feed and
        acknowledge everything it returned. Until the backlog has been drained
        once, its sales are only recorded and acknowledged, so weeks of queued
        purchases never replay as fresh sales; a full page keeps seeding on the
        next tick."""
        now = time.time()
        if now - self._last_sales < self.sales_seconds or not self._ledger_configured():
            return
        self._last_sales = now
        try:
            r = requests.get(f"{self.ledger_url}/events", timeout=30, headers=self._ledger_headers())
            r.raise_for_status()
            events = (r.json() or {}).get("events") or []
        except requests.RequestException as e:
            log(f"ledger fetch: {e}", "WARN")
            return
        if not events:
            if not self.state.get("ledger_seeded"):
                self.state["ledger_seeded"] = True
                save_state(self.state)
            return
        seeding = not self.state.get("ledger_seeded")
        processed = self.state.setdefault("seen_events", [])
        seen = set(processed)
        pings = []
        feed_entries = []
        for entry in events:
            event_id = entry.get("event_id") or ""
            project_name = (entry.get("project") or "").strip()
            if event_id in seen:
                continue
            seen.add(event_id)
            project = (self._apple_project(project_name[len("apple:"):])
                       if project_name.startswith("apple:") else None)
            if project is None:
                log(f"ledger event for unknown project {project_name!r}", "WARN")
                continue
            try:
                event = json.loads(entry.get("payload") or "{}")
            except (json.JSONDecodeError, TypeError):
                continue
            if not self._is_money_event(event):
                continue
            key = self._sale_key(event, event_id)
            if seeding:
                self._claim_sale(key, now)
                self._mark_sold(project["name"])
                continue
            if not self._claim_sale(key, now):
                log(f"ledger duplicate sale {key} ({event_id}); skipping", "INFO")
                continue
            first_ever = not self._has_sold(project["name"])
            sale_day = datetime.fromtimestamp(
                (event.get("event_timestamp_ms") or 0) / 1000, tz=timezone.utc
            ).date().isoformat()
            first_today = (self.state.get("sale_days") or {}).get(project["name"]) != sale_day
            line = self._sale_line(project, event)
            if line:
                pings.append(line)
                feed_entries.append(self._feed_purchase(
                    project, event, line, event_id, "app_store",
                    first_ever=first_ever, first_today=first_today,
                ))
        self.state["seen_events"] = (processed + list(seen - set(processed)))[-1000:]
        if seeding:
            if len(events) < LEDGER_PAGE:
                self.state["ledger_seeded"] = True
            log(f"ledger seeding: {len(events)} queued events acknowledged without pings")
        if feed_entries:
            self._feed_emit(feed_entries)
        save_state(self.state)
        if pings:
            log(f"ledger sales: {'; '.join(pings)}")
        try:
            ids = [e["id"] for e in events]
            r = requests.post(f"{self.ledger_url}/ack", timeout=30, json={"ids": ids},
                              headers=self._ledger_headers())
            r.raise_for_status()
        except requests.RequestException as e:
            log(f"ledger ack: {e}", "WARN")

    # ----------------------------------------------------------------- reviews

    @staticmethod
    def _review_line(name, attrs):
        stars = "⭐" * (attrs.get("rating") or 1)
        title = (attrs.get("title") or "").strip()
        body = (attrs.get("body") or "").strip()
        text = (title or body).replace("\n", " ")[:120]
        nick = (attrs.get("reviewerNickname") or "user").strip()
        flag = StoreBot._flag(attrs.get("territory"))
        if text:
            return f"{stars} {name} — “{text}” — {nick} {flag}".strip()
        return f"{stars} {name} — {nick} {flag}".strip()

    @staticmethod
    def _unique_reviews(reviews):
        """One row per review id, so a page that lists a review twice pings once."""
        unique = {}
        for review in reviews:
            if review.get("id"):
                unique[review["id"]] = review
        return list(unique.values())

    @staticmethod
    def _review_fingerprint(app_id, attrs):
        """A review's content identity: whatever id Apple re-imports it under
        (an app transfer, a storefront merge), the same words from the same
        reviewer at the same moment are one review."""
        parts = [
            str(app_id),
            attrs.get("reviewerNickname") or "",
            attrs.get("title") or "",
            attrs.get("body") or "",
            str(attrs.get("createdDate") or ""),
        ]
        return hashlib.sha1("\x00".join(parts).encode("utf-8")).hexdigest()

    def _claim_review(self, seen, fingerprints, app_id, review, now):
        """True for a review never pinged before, false for a repeat, claiming
        its id and its content so neither a re-listed page nor a re-imported
        review can ping twice."""
        rid = review.get("id")
        if not rid:
            return False
        attrs = review.get("attributes") or {}
        fingerprint = self._review_fingerprint(app_id, attrs)
        known = seen.setdefault(app_id, [])
        if rid in known or fingerprint in fingerprints:
            return False
        seen[app_id] = (known + [rid])[-200:]
        fingerprints[fingerprint] = now
        cutoff = now - REVIEW_FP_SECONDS
        for old, stamp in list(fingerprints.items()):
            if stamp < cutoff:
                fingerprints.pop(old, None)
        if len(fingerprints) > REVIEW_FP_MAX:
            excess = len(fingerprints) - REVIEW_FP_MAX
            for old, _ in sorted(fingerprints.items(), key=lambda item: item[1])[:excess]:
                fingerprints.pop(old, None)
        return True

    def _app_versions(self, app_id):
        """An app's App Store versions as (id, platform, created), the newest
        first, none for an app that is gone, or None when App Store Connect did
        not answer."""
        cached = self._versions_cache.get(app_id)
        if cached and time.time() - cached["at"] < VERSION_LIST_SECONDS:
            return cached["versions"]
        try:
            data = self.asc_get(
                f"/v1/apps/{app_id}/appStoreVersions?limit=200"
                "&fields[appStoreVersions]=platform,createdDate")
        except requests.RequestException as e:
            if getattr(e.response, "status_code", None) != 404:
                log(f"versions {app_id}: {e}", "WARN")
                return None
            data = {}
        versions = []
        for version in data.get("data") or []:
            attrs = version.get("attributes") or {}
            store = VERSION_STORES.get(attrs.get("platform"))
            if store:
                versions.append((version["id"], store, self._feed_iso_ms(attrs.get("createdDate"))))
        versions.sort(key=lambda version: -version[2])
        self._versions_cache[app_id] = {"at": time.time(), "versions": versions}
        return versions

    def _reviews_known(self, version_id, since):
        """The ids of a version's reviews when they were read at `since` or
        later, else None."""
        cached = self._version_reviews.get(version_id)
        return cached["ids"] if cached and cached["at"] >= since else None

    def _reviews_of_version(self, version_id, since):
        """The ids of the reviews written about one version, read at `since` or
        later, or None when App Store Connect did not answer."""
        known = self._reviews_known(version_id, since)
        if known is not None:
            return known
        at = time.time()
        try:
            data = self.asc_get(
                f"/v1/appStoreVersions/{version_id}/customerReviews?limit=200&fields[customerReviews]=rating")
        except requests.RequestException as e:
            log(f"version reviews {version_id}: {e}", "WARN")
            return None
        ids = {review.get("id") for review in data.get("data") or []}
        self._version_reviews[version_id] = {"at": at, "ids": ids}
        return ids

    def _review_store(self, app_id, review_id, created, since):
        """The platform a written review was left on: `ios`, `mac`, `tv` or
        `vision`. App Store Connect names none on the review itself, but lists
        the reviews of each version, and a version is of one platform, so the
        versions made before the review are asked from the newest back, with
        answers no older than `since`, when the review was first seen. An empty
        string means no version claims it, None that it is not known yet: App
        Store Connect did not answer, or this poll has read its share."""
        versions = self._app_versions(app_id)
        if versions is None:
            return None
        stores = {store for _, store, _ in versions}
        if len(stores) == 1:
            return stores.pop()
        older = [version for version in versions if version[2] <= created]
        for start in range(0, len(older), VERSION_READS_AT_ONCE):
            batch = older[start:start + VERSION_READS_AT_ONCE]
            reads = sum(self._reviews_known(version[0], since) is None for version in batch)
            if reads and self._version_reads >= VERSION_READS_PER_POLL:
                return None
            self._version_reads += reads
            with ThreadPoolExecutor(VERSION_READS_AT_ONCE) as pool:
                listed = list(pool.map(lambda version: self._reviews_of_version(version[0], since), batch))
            for (_, store, _), ids in zip(batch, listed):
                if ids and review_id in ids:
                    return store
            if None in listed:
                return None
        return ""

    def _feed_place(self):
        """Gives every review and rating in the feed that was written before the
        feed told platforms its own; what this poll cannot settle waits for the
        next."""
        stores = self.state.get("rating_stores") or {}
        changed = False
        for entry in self._feed_entries:
            if "platform" in entry or entry.get("kind") not in ("review", "rating"):
                continue
            app_id = str(entry.get("app_id") or "")
            if entry["kind"] == "rating":
                store = stores.get(app_id)
            else:
                store = self._review_store(
                    app_id, str(entry.get("id") or "").partition(":")[2],
                    int(entry.get("at") or 0), int(entry.get("received_at") or 0) / 1000)
            if store is not None:
                entry["platform"] = store
                changed = True
        if changed:
            self._feed_write()

    def _tick_reviews(self):
        """Poll App Store Connect customerReviews and ping every new written
        review at any star level, then sweep storefront rating counts so
        stars-only ratings — invisible to customerReviews — ping too.

        Storefront counts lag and include written reviews, so each written
        ping banks a per-territory "pending" count that the sweep consumes
        when the storefront count catches up; the remainder is the
        stars-only delta. A count that rises first is told at once, and its
        words take its place when they come. First run baselines both silently so history
        never replays."""
        now = time.time()
        if now - self._last_review < self.review_seconds:
            return
        self._last_review = now
        self._version_reads = 0
        try:
            self._ensure_apps()
        except requests.RequestException as e:
            log(f"apps list: {e}", "WARN")
            return
        seen = self.state.setdefault("reviews_seen", {})
        pending = self.state.setdefault("review_pending", {})
        fingerprints = self.state.setdefault("review_fingerprints", {})
        pings = []
        feed_entries = []
        seed_entries = []
        seed_needed = not self.state.get("feed_seeded")
        history_needed = not self.state.get("feed_reviews_seeded")
        dirty = self._pending_expire(pending)
        for app in self._apps_cache["apps"]:
            app_id = app["id"]
            name = app["attributes"].get("name", "?")
            try:
                data = self.asc_get(
                    f"/v1/apps/{app_id}/customerReviews?limit=200&sort=-createdDate&include=response")
            except requests.RequestException as e:
                log(f"reviews {name}: {e}", "WARN")
                continue
            reviews = self._unique_reviews(data.get("data") or [])
            self._feed_mark_answered(reviews)
            dirty = self._follow_edits(app_id, name, reviews) or dirty
            first_poll = app_id not in seen
            if seed_needed or history_needed:
                for rv in reviews:
                    attrs = rv.get("attributes") or {}
                    line = self._review_line(name, attrs)
                    seed_entries.append(self._feed_review(
                        app_id, rv.get("id"), name, attrs, line, backfilled=True,
                        answered=self._answered(rv)))
                dirty = True
            if first_poll:
                for rv in reviews:
                    self._claim_review(seen, fingerprints, app_id, rv, now)
                dirty = True
                continue
            known = set(seen.get(app_id) or [])
            for rv in reviews:
                if rv.get("id") not in known:
                    continue
                fingerprint = self._review_fingerprint(app_id, rv.get("attributes") or {})
                if fingerprint not in fingerprints:
                    fingerprints[fingerprint] = now
                    dirty = True
            fresh = [rv for rv in reviews if rv.get("id") not in known]
            if not fresh:
                continue
            dirty = True
            for rv in fresh:
                if not self._claim_review(seen, fingerprints, app_id, rv, now):
                    continue
                attrs = rv["attributes"]
                store = self._review_store(
                    app_id, rv.get("id"), self._feed_iso_ms(attrs.get("createdDate")), now)
                line = self._review_line(name, attrs)
                if self._review_moved(app_id, store, name, attrs, rv.get("id"), reviews):
                    feed_entries.append(self._feed_review(
                        app_id, rv.get("id"), name, attrs, line, answered=self._answered(rv), store=store))
                    continue
                key = self._rating_key(app_id, store)
                if not self._rating_worded(key, attrs):
                    pend = pending.setdefault(key, {})
                    terr = (attrs.get("territory") or "").upper()
                    rating = attrs.get("rating") or 1
                    banked = pend.get(terr) or [0, 0]
                    pend[terr] = [min(banked[0] + 1, 50), min(banked[1] + rating, 250), now]
                pings.append(line)
                feed_entries.append(self._feed_review(
                    app_id, rv.get("id"), name, attrs, line, answered=self._answered(rv), store=store))
        if seed_needed or history_needed:
            self._feed_emit(seed_entries)
            if not FEED_FILE.exists():
                self._feed_write()
            self.state["feed_seeded"] = True
            self.state["feed_reviews_seeded"] = True
            dirty = True
        if feed_entries:
            self._feed_emit(feed_entries)
        if dirty:
            save_state(self.state)
        if pings:
            log(f"new reviews: {len(pings)}")
        self._sweep_ratings()
        self._seed_rating_history()
        self._feed_place()

    @staticmethod
    def _pending_expire(pending):
        """Forgets written reviews the storefront counts never caught up with:
        they were counted already, and one kept for good would swallow the next
        rating of its country."""
        cutoff = time.time() - CHANGE_MATCH_SECONDS
        dropped = False
        for key, territories in list(pending.items()):
            for territory, banked in list(territories.items()):
                if len(banked) < 3 or banked[2] < cutoff:
                    territories.pop(territory)
                    dropped = True
            if not territories:
                pending.pop(key)
        return dropped

    def _rating_worded(self, key, attrs):
        """True when a new written review is a rating the feed already told
        without words, because the storefront counted it before App Store
        Connect listed it. The review takes that rating's place in the feed."""
        app_id, store = self._rating_place(key)
        stars = int(attrs.get("rating") or 1)
        country = self._feed_country(attrs.get("territory"))
        since = (time.time() - CHANGE_MATCH_SECONDS) * 1000
        written = self._feed_iso_ms(attrs.get("createdDate"))
        told = [
            entry for entry in self._feed_entries
            if entry.get("kind") == "rating" and entry.get("source") == "itunes"
            and entry.get("app_id") == app_id and entry.get("platform") == store
            and entry.get("country") == country and max(since, written) <= int(entry.get("at") or 0)
            and entry["rating"].get("stars") in (stars, None)
        ]
        if not told:
            return False
        entry = max(told, key=lambda entry: (entry["rating"]["stars"] is not None, -entry["at"]))
        if entry["rating"]["count"] > 1:
            entry["rating"]["count"] -= 1
            entry["text"] = f"{entry['app']} — {entry['rating']['count']} new ratings {self._flag(country)}".strip()
        else:
            self._feed_entries.remove(entry)
        return True

    def _fix_rating_history_times(self):
        """Rating history is not a point event; keep its feed time unknown."""
        if self.state.get("rating_history_times_fixed"):
            return
        changed = False
        for entry in self._feed_entries:
            if entry.get("kind") != "rating":
                continue
            if not (entry.get("rating") or {}).get("summary"):
                continue
            if entry.get("at") != 0:
                entry["at"] = 0
                changed = True
        if changed:
            self._feed_write()
        self.state["rating_history_times_fixed"] = True
        save_state(self.state)

    def _seed_rating_history(self):
        """One-time all-time rating totals for the feed, one card per app."""
        if self.state.get("feed_ratings_seeded"):
            return
        try:
            self._ensure_apps()
        except requests.RequestException as e:
            log(f"rating history apps: {e}", "WARN")
            return
        counts = self.state.get("rating_counts") or {}
        avgs = self.state.get("rating_avgs") or {}
        entries = []
        for app in self._apps_cache["apps"]:
            app_id = app["id"]
            name = app["attributes"].get("name", "?")
            territories = counts.get(app_id) or {}
            total = sum(int(value or 0) for value in territories.values())
            if total <= 0:
                continue
            weighted = sum(
                float((avgs.get(app_id) or {}).get(country) or 0) * int(value or 0)
                for country, value in territories.items()
            )
            average = weighted / total if total else 0.0
            entries.append(self._feed_rating_history(
                app_id, name, total, round(average, 2)))
        if entries:
            self._feed_emit(entries)
        if not FEED_FILE.exists():
            self._feed_write()
        self.state["feed_ratings_seeded"] = True
        save_state(self.state)
        log(f"rating history: {len(entries)} apps")

    def _rating_stores_due(self):
        """The App Store beside the plain lookup's that this sweep reads too:
        the one read longest ago, so no sweep asks for all of them at once,
        which the lookup answers with 403."""
        now = time.time()
        store = min(RATING_STORES, key=lambda name: self._last_store_sweep.get(name, 0.0))
        if now - self._last_store_sweep.get(store, 0.0) < RATING_STORE_SECONDS:
            return {}
        self._last_store_sweep[store] = now
        return {store: RATING_STORES[store]}

    @staticmethod
    def _lookup(ids, country, entity=None):
        """The public lookup's apps in one storefront, on one platform's App
        Store when an entity names it, or None when it did not answer. Apple's
        cache keeps an address for a day, so each one is asked for once only."""
        params = {"id": ids, "country": country, "_": time.time_ns()}
        if entity:
            params["entity"] = entity
        try:
            r = requests.get("https://itunes.apple.com/lookup", timeout=30, params=params)
            r.raise_for_status()
            return r.json().get("results") or []
        except (requests.RequestException, ValueError) as e:
            log(f"ratings lookup {country}{f' {entity}' if entity else ''}: {e}", "WARN")
            return None

    @staticmethod
    def _page_stars(app_id, store, country):
        """How many ratings of each star, five first, an app's own page in one
        storefront shows, or None when it cannot be read."""
        try:
            r = requests.get(f"https://apps.apple.com/{country}/app/id{app_id}", timeout=20,
                             params={"platform": STORE_PAGE_PLATFORMS.get(store, "iphone")},
                             headers={"User-Agent": STORE_PAGE_AGENT})
            r.raise_for_status()
        except requests.RequestException as e:
            log(f"store page {app_id} {country}: {e}", "WARN")
            return None
        found = STORE_PAGE_STARS.search(r.text)
        stars = [int(n) for n in found.group(2).split(",")] if found else []
        return stars if len(stars) == 5 and sum(stars) == int(found.group(1)) else None

    def _stars_now(self, key, country, n, total):
        """The page's ratings of each star when they are the `n` ratings that
        add up to `total` which the lookup just told, or None. They are kept,
        and what was kept before is returned beside them."""
        stars = self._page_stars(*self._rating_place(key), country)
        if not stars or sum(stars) != n or self._stars_sum(stars) != round(total):
            return None, None
        kept = self.state.setdefault("rating_stars", {}).setdefault(key, {})
        before = kept.get(country)
        kept[country] = stars
        return stars, before

    @staticmethod
    def _stars_sum(stars):
        return sum(n * (5 - place) for place, n in enumerate(stars))

    @staticmethod
    def _stars_gained(stars, before, count):
        """The stars of each of `count` new ratings, or None unless `before` and
        those alone make up `stars`."""
        gained = [n - old for n, old in zip(stars or [], before or [])]
        if not gained or min(gained) < 0 or sum(gained) != count:
            return None
        return [5 - place for place, n in enumerate(gained) for _ in range(n)]

    @staticmethod
    def _stars_swapped(stars, before):
        """What one rating went from and to between two reads of the page, or
        (None, None) when anything else moved too."""
        moves = [n - old for n, old in zip(stars or [], before or [])]
        if sorted(moves) != [-1, 0, 0, 0, 1]:
            return None, None
        return 5 - moves.index(-1), 5 - moves.index(1)

    def _seed_stars(self):
        """Reads the page of a few storefronts whose ratings of each star are
        not known yet, so the next new rating there can be told by its stars."""
        kept = self.state.setdefault("rating_stars", {})
        missing = [
            (key, country, high) for key, countries in (self.state.get("rating_highs") or {}).items()
            for country, high in countries.items()
            if high[0] and (self.state["rating_counts"].get(key) or {}).get(country) == high[0]
            and sum((kept.get(key) or {}).get(country) or []) != high[0]
        ]
        random.shuffle(missing)
        read = [self._stars_now(key, country, high[0], high[1])[0] for key, country, high in missing[:STORE_PAGE_SEEDS]]
        return any(read)

    def _storefront_ratings(self, ids, country, stores):
        """One storefront's ratings as (App Store id, platform, whether the
        plain lookup said so, ratings, average), the plain lookup's first and
        then each store's in `stores`. The lookup answers an entity it does not know as if none was named, so a
        store that lists the very apps the plain lookup does is not that store
        and is left out, as is an app whose plain answer is that store's
        already."""
        plain = {str(app.get("trackId") or ""): app for app in self._lookup(ids, country) or []}
        if not plain:
            return []
        places = {
            app_id: "mac" if app.get("kind") == "mac-software" else "ios"
            for app_id, app in plain.items()
        }
        found = [(app_id, places[app_id], True, app) for app_id, app in plain.items()]
        for store, entity in stores.items():
            apps = {str(app.get("trackId") or ""): app for app in self._lookup(ids, country, entity) or []}
            if set(apps) != set(plain):
                found += [(app_id, store, False, app) for app_id, app in apps.items() if places.get(app_id) != store]
        return [
            (app_id, store, told, app.get("userRatingCount") or 0, app.get("averageUserRating") or 0.0)
            for app_id, store, told, app in found
        ]

    def _sweep_ratings(self):
        """Diff per-storefront userRatingCount against a high-water baseline
        and ping stars-only ratings: the count delta minus the written
        reviews already pinged (banked per territory by _tick_reviews).

        The ASC API has no rating-count endpoint, so the public iTunes lookup
        is the only source; one request per storefront returns every app at
        once. The lookup's count wobbles — stale CDN caches and Apple
        re-tallies can read lower than moments before — so the baseline is
        the highest count ever accepted: only a count above it is a new
        rating, a regression is absorbed and logged. A sum
        that moves while the count stands still is a rating someone changed
        (_follow_stars). When exactly one
        stars-only rating is new, the accepted and new storefront sums solve
        for its star value; otherwise the ping carries the count and the
        average move. First observation of a storefront baselines silently.

        A pre-2026-09-12 state carries counts but no watermarks; migrating
        at the persisted count could replay history if that count lagged a
        wobble peak. Migration therefore seeds each watermark provisionally:
        one sweep confirms the seed with an unchanged read before any higher
        read may ping.

        An app's Mac and Apple TV ratings are counted apart from the iPhone and
        iPad's, which the plain lookup answers for, so those two stores are swept
        beside it in turn, each platform on its own baseline."""
        apps = self._apps_cache["apps"]
        if not apps:
            return
        ids = ",".join(a["id"] for a in apps)
        titles = {a["id"]: a["attributes"].get("name", "?") for a in apps}
        names = {
            f"{app_id}{suffix}": title for app_id, title in titles.items()
            for suffix in ("", *(f":{store}" for store in RATING_STORES))
        }
        stores = self._rating_stores_due()
        counts = self.state.setdefault("rating_counts", {})
        avgs = self.state.setdefault("rating_avgs", {})
        highs = self.state.setdefault("rating_highs", {})
        pend_all = self.state.setdefault("review_pending", {})
        holds = self.state.setdefault("rating_holds", {})
        plain_stores = self.state.setdefault("rating_stores", {})
        hold_seconds = max(self.review_seconds * 2 + 300, 3600)
        terr_of = {v: k for k, v in TERRITORY_ALPHA2.items()}
        dirty = False
        feed_entries = []

        def read(country):
            return country, self._storefront_ratings(ids, country, stores)

        with ThreadPoolExecutor(RATING_WORKERS) as pool:
            for country, ratings in pool.map(read, sorted(set(TERRITORY_ALPHA2.values()))):
                for app_id, store, plain, n, avg in ratings:
                    if app_id not in titles:
                        continue
                    if plain:
                        plain_stores[app_id] = store
                    key = self._rating_key(app_id, store)
                    old = (counts.get(key) or {}).get(country)
                    old_avg = avgs.get(key, {}).get(country, 0.0)
                    high = (highs.get(key) or {}).get(country)
                    if old is None:
                        counts.setdefault(key, {})[country] = n
                        avgs.setdefault(key, {})[country] = avg
                        highs.setdefault(key, {})[country] = [n, avg * n, 0]
                        dirty = True
                        continue
                    if high is None:
                        high = [old, old_avg * old, 1]
                        highs.setdefault(key, {})[country] = high
                    dirty = self._follow_stars(key, names[key], country, n, avg, hold_seconds) or dirty
                    if n == old:
                        if avg != old_avg:
                            avgs.setdefault(key, {})[country] = avg
                            dirty = True
                        if high[2]:
                            high[2] = 0
                            dirty = True
                        continue
                    counts[key][country] = n
                    avgs[key][country] = avg
                    dirty = True
                    if n < high[0]:
                        log(f"ratings {names[key]} {country} "
                            f"regressed {high[0]}→{n}; absorbing")
                        continue
                    delta = n - high[0]
                    terr = terr_of.get(country, "")
                    pend = pend_all.get(key) or {}
                    banked = pend.get(terr) or [0, 0]
                    consumed = min(delta, banked[0])
                    written_sum = (banked[1] if consumed == banked[0]
                                   else round(banked[1] * consumed / banked[0]))
                    if consumed:
                        left = banked[0] - consumed
                        if left:
                            pend[terr] = [left, banked[1] - written_sum]
                        else:
                            pend.pop(terr, None)
                        if pend:
                            pend_all[key] = pend
                        else:
                            pend_all.pop(key, None)
                    stars_only = delta - consumed
                    if stars_only <= 0:
                        highs[key][country] = [n, avg * n, 0]
                    elif high[2]:
                        log(f"ratings {names[key]} {country}: first read after "
                            f"seed, holding {stars_only} new unconfirmed")
                        highs[key][country] = [n, avg * n, 1]
                    else:
                        new_sum = avg * n - high[1]
                        acc_avg = high[1] / high[0] if high[0] else old_avg
                        guess = None
                        if stars_only == 1:
                            star = new_sum - written_sum
                            if abs(star - round(star)) <= 0.25 and 1 <= round(star) <= 5:
                                guess = round(star)
                        holds.setdefault(key, {})[country] = {
                            "stars": stars_only,
                            "n": n,
                            "avg": avg,
                            "acc_avg": acc_avg,
                            "star_guess": guess,
                            "each": self._stars_gained(
                                *self._stars_now(key, country, n, avg * n), stars_only),
                            "seen_at": time.time(),
                        }
                        highs[key][country] = [n, avg * n, 0]
        dirty = self._seed_stars() or bool(holds) or dirty
        for key, countries in holds.items():
            for country, seen in countries.items():
                if key in names:
                    feed_entries += self._new_ratings(key, names[key], country, seen)
        holds.clear()
        if feed_entries:
            self._feed_emit(feed_entries)
        elif dirty or not getattr(self, "_feed_ratings_written", False):
            self._feed_write()
        if dirty:
            save_state(self.state)
        for entry in feed_entries:
            log(f"new rating: {entry['text']}")

    def _new_ratings(self, key, name, country, seen):
        """The feed's entries for one storefront's new ratings: one for each when
        its stars are known, else one for them all."""
        flag = self._flag(country)
        each = seen.get("each") or ([seen["star_guess"]] if seen["stars"] == 1 and seen.get("star_guess") else [])
        if each:
            return [
                self._feed_rating(
                    key, name, country, {**seen, "stars": 1, "star_guess": star, "n": seen["n"] - place},
                    f"{'⭐' * star} {name} — rating only {flag}".strip())
                for place, star in enumerate(each)
            ]
        words = (f"new rating, avg {seen['avg']:.1f}" if seen["stars"] == 1 else
                 f"{seen['stars']} new ratings (avg {seen['acc_avg']:.1f}→{seen['avg']:.1f})")
        return [self._feed_rating(key, name, country, seen, f"{name} — {words} {flag}".strip())]

    # ------------------------------------------------------------------ loop

    def _app_monetizes(self, app_id):
        """True when an ASC app has any in-app purchase or subscription group,
        i.e. it can earn money that only Apple's notifications report live."""
        for path in (f"/v1/apps/{app_id}/inAppPurchasesV2?limit=1",
                     f"/v1/apps/{app_id}/subscriptionGroups?limit=1"):
            try:
                if self.asc_get(path).get("data"):
                    return True
            except requests.RequestException as e:
                log(f"coverage iap {app_id}: {e}", "WARN")
        return False

    def _coverage_gaps(self):
        """Apps that can take money but whose App Store notifications do not
        reach the ledger, so their sales land a day later via the sweep."""
        self._ensure_apps()
        unwired = []
        for app in self._apps_cache["apps"]:
            name = app["attributes"].get("name", "?")
            if self._is_live_covered(name):
                continue
            if self._app_monetizes(app["id"]):
                unwired.append(name)
        return sorted(unwired)

    @staticmethod
    def _coverage_text(unwired):
        if not unwired:
            return "\u2705 every earning app reports its sales to the ledger."
        return ("\u26a0\ufe0f sales that land next-day via the App Store sweep, not live "
                "(App Store notifications do not reach the ledger): " + ", ".join(unwired))

    def _tick_coverage(self):
        """Every 6h, list the apps that can take money but are not wired to the
        live path and write a changed list into the feed, where Libra shows it
        as something that needs the founder."""
        now = time.time()
        if now - self._last_coverage < 21600:
            return
        self._last_coverage = now
        unwired = self._coverage_gaps()
        signature = json.dumps(unwired, sort_keys=True)
        if signature == self.state.get("coverage_sig") and "coverage_unwired" in self.state:
            return
        self.state["coverage_sig"] = signature
        self.state["coverage_unwired"] = unwired
        save_state(self.state)
        self._feed_write()
        log(f"coverage: {self._coverage_text(unwired)}")

    def run_forever(self):
        try:
            self.tg_api("setMyCommands", {"commands": [{"command": c, "description": d} for c, d in COMMANDS]})
        except RuntimeError as e:
            log(f"setMyCommands: {e}", "WARN")
        if "update_offset" not in self.state:
            self._drain_backlog()
        self._feed_heartbeat(force=True)
        self._backfill_appstore_feed()
        self._seed_sold_apps()
        self._fix_rating_history_times()
        log("storebot online")
        while True:
            self._feed_heartbeat()
            for tick in (self._tick_sales, self._tick_appstore,
                         self._tick_reviews, self._tick_coverage):
                try:
                    tick()
                except Exception as e:
                    log(f"{tick.__name__}: {e}", "ERROR")
            try:
                updates = self.tg_api("getUpdates", {
                    "offset": self.state.get("update_offset", 0), "timeout": 25,
                    "allowed_updates": ["message", "callback_query"]}, timeout=40)
            except RuntimeError as e:
                log(f"getUpdates: {e}", "WARN")
                time.sleep(5)
                continue
            for u in updates or []:
                self.state["update_offset"] = u["update_id"] + 1
                save_state(self.state)
                if u.get("callback_query"):
                    try:
                        self._forward_callback(u["callback_query"])
                    except Exception as e:
                        log(f"callback forwarding: {e}", "ERROR")
                    continue
                msg = u.get("message") or {}
                chat_id = str((msg.get("chat") or {}).get("id", ""))
                text = (msg.get("text") or "").strip()
                if not text or chat_id not in self.chat_ids:
                    continue
                try:
                    self.handle(text)
                except Exception as e:
                    log(f"handler error for {text!r}: {e}", "ERROR")
                    try:
                        self.send(f"⚠️ error handling that: {e}")
                    except RuntimeError:
                        pass

    def _forward_callback(self, query):
        """Hand a tapped inline button to the program named before the first
        colon of its data, with the callback query as JSON on stdin. The
        program answers the tap with this bot's token. A tap from another
        chat, for an unknown program, or one the program fails on is answered
        here, so the button stops loading and says why."""
        chat_id = str(((query.get("message") or {}).get("chat") or {}).get("id", ""))
        program = CALLBACK_PROGRAMS.get((query.get("data") or "").partition(":")[0])
        problem = None
        if chat_id not in self.chat_ids or not program:
            problem = "Nothing here handles this button."
        else:
            try:
                done = subprocess.run([program, "callback"], input=json.dumps(query), text=True,
                                      capture_output=True, timeout=CALLBACK_TIMEOUT)
                if done.returncode != 0:
                    problem = f"{program} could not take that."
                    log(f"{program} callback: exit {done.returncode}: {done.stderr.strip()[-300:]}", "ERROR")
            except (OSError, subprocess.TimeoutExpired) as e:
                problem = f"{program} could not take that."
                log(f"{program} callback: {e}", "ERROR")
        if not problem:
            return
        try:
            self.tg_api("answerCallbackQuery", {"callback_query_id": query.get("id"), "text": problem,
                                                "show_alert": True}, retry=False)
        except RuntimeError as e:
            log(f"answerCallbackQuery: {e}", "WARN")

    def _backfill_appstore_feed(self):
        """Seed recent App Store sales into the feed once, without Telegram."""
        if self.state.get("feed_sales_seeded"):
            return
        try:
            self._ensure_apps()
        except requests.RequestException as e:
            log(f"feed backfill apps: {e}", "WARN")
            return
        known = set()
        for entry in self._feed_entries:
            if entry.get("kind") != "purchase":
                continue
            try:
                stamp = datetime.fromtimestamp(
                    int(entry.get("at") or 0) / 1000, tz=timezone.utc
                ).date().isoformat()
                purchase = entry.get("purchase") or {}
                known.add((
                    entry.get("app"), entry.get("country"),
                    round(float(purchase.get("amount") or 0), 2), stamp,
                ))
            except (TypeError, ValueError):
                continue
        entries = []
        today = date.today()
        for offset in range(1, 15):
            day = today - timedelta(days=offset)
            try:
                rows = self.asc_sales(day)
            except requests.RequestException as e:
                log(f"feed backfill sales {day}: {e}", "WARN")
                continue
            if not rows:
                continue
            day_at = int(datetime(day.year, day.month, day.day, 12,
                                  tzinfo=timezone.utc).timestamp() * 1000)
            fresh = []
            self._asc_money_pings(
                rows, fresh, day.isoformat(),
                backfill_at=day_at, backfilled=True, include_live=True,
            )
            for entry in fresh:
                purchase = entry.get("purchase") or {}
                signature = (
                    entry.get("app"), entry.get("country"),
                    round(float(purchase.get("amount") or 0), 2), day.isoformat(),
                )
                if signature in known:
                    continue
                entries.append(entry)
        if entries:
            self._feed_emit(entries)
        if not FEED_FILE.exists():
            self._feed_write()
        self.state["feed_sales_seeded"] = True
        save_state(self.state)
        log(f"feed backfill: {len(entries)} App Store sale rows")

    def _tick_appstore(self):
        """Daily sweep of Apple's SALES report — catches every revenue row the
        ledger cannot report live (paid downloads + IAPs/subs of apps whose
        notifications do not reach it). Apple publishes DAILY reports with ~1
        day lag and an unpredictable hour, so it retries every 10 min all day;
        apps the ledger covers are suppressed so a sale never pings twice."""
        now = datetime.now()
        today = now.strftime("%Y-%m-%d")
        if self.state.get("last_as_check") == today:
            return
        if time.time() - getattr(self, "_last_as_try", 0.0) < 600:
            return
        self._last_as_try = time.time()
        try:
            rows = self.asc_sales(date.today() - timedelta(days=1))
            if rows is None:
                log("appstore: yesterday's SALES report not published yet, will retry")
                return
            self._ensure_apps()
        except requests.RequestException as e:
            log(f"appstore check failed: {e}", "WARN")
            return
        feed_entries = []
        report_day = (date.today() - timedelta(days=1)).isoformat()
        pings = self._asc_money_pings(rows, feed_entries, report_day)
        if feed_entries:
            self._feed_emit(feed_entries)
        self.state["last_as_check"] = today
        save_state(self.state)
        if pings:
            log(f"appstore sales: {'; '.join(pings)}")

    def _drain_backlog(self):
        try:
            updates = self.tg_api("getUpdates", {"offset": -1, "timeout": 0}, timeout=15) or []
            self.state["update_offset"] = updates[-1]["update_id"] + 1 if updates else 0
        except RuntimeError as e:
            log(f"backlog drain: {e}", "WARN")
            self.state["update_offset"] = 0
        save_state(self.state)

    def handle(self, text):
        cmd, _, rest = text.partition(" ")
        cmd = cmd.split("@")[0].lower()
        if cmd in ("/help", "/start"):
            self.send("Commands:\n" + "\n".join(f"/{c} — {d}" for c, d in COMMANDS))
        elif cmd == "/status":
            self.send(self._status_text())
        elif cmd == "/coverage":
            self.send(self._coverage_text(self._coverage_gaps()))
        elif cmd.startswith("/"):
            self.send("Unknown command. /help")
        else:
            self.send("Use /help for commands.")

    def selftest(self):
        ok = True

        def check(label, fn):
            nonlocal ok
            try:
                value = fn()
                print(f"  ok  {label}: {value}")
                return True
            except Exception as e:
                ok = False
                print(f"FAIL  {label}: {e}")
                return False

        print(f"config: token={'set' if self.token else 'MISSING'} "
              f"chats={self.chat_ids} vendor={self.vendor or 'MISSING'}")
        if not self.vendor:
            ok = False

        def _asc():
            yesterday = date.today() - timedelta(days=1)
            rows = self.asc_sales(yesterday)
            units = sum(int(r.get("Units") or 0) for r in rows) if rows else 0
            return f"yesterday {yesterday}: {units} units across {len(rows or [])} rows"
        check("asc jwt + sales report", _asc)

        def _ledger():
            if not self._ledger_configured():
                raise RuntimeError("STOREBOT_LEDGER_URL, _SECRET and _APP_ID are required")
            r = requests.get(f"{self.ledger_url}/events", timeout=30, headers=self._ledger_headers())
            r.raise_for_status()
            return f"ledger ok, {len((r.json() or {}).get('events') or [])} queued events"
        check("ledger sale queue", _ledger)

        print("SELFTEST " + ("PASS" if ok else "FAIL"))
        return 0 if ok else 1


CALLBACK_PROGRAMS = {"rounds": "rounds"}
CALLBACK_TIMEOUT = 90

COMMANDS = [
    ("status", "bot health"),
    ("coverage", "apps whose sales reach the ledger a day late"),
    ("help", "list commands"),
]


def main():
    bot = StoreBot()

    def on_sigterm(signum, frame):
        save_state(bot.state)
        sys.exit(0)

    signal.signal(signal.SIGTERM, on_sigterm)
    return bot.run()


if __name__ == "__main__":
    sys.exit(main())

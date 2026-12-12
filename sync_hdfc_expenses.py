#!/usr/bin/env python3
"""Sync bank expenses from Gmail to Google Sheets using gog or gws."""

from __future__ import annotations

import argparse
import email.utils
import json
import os
import re
import shutil
import subprocess
import sys
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple

from gmail_message_body import gmail_body_text
from google_workspace_cli import run_gws_operation, validate_google_cli


DEFAULT_STATE_FILE = ".hdfc_sync_state.json"
DEFAULT_UNPARSED_FILE = ".hdfc_unparsed.json"
DEFAULT_DEBUG_UNPARSED_FILE = ".hdfc_unparsed_debug.json"
DEFAULT_HEALTH_FILE = ".hdfc_health.json"
DEFAULT_TAB = "Transactions"
DEFAULT_LOOKBACK_DAYS = 90
# Re-scan this many days before the last run so a stalled/sparse sync
# recovers mail instead of letting it age out of the lookback window.
DEFAULT_SEARCH_BUFFER_DAYS = 3
# Warn if the newest sheet transaction is older than this (sync likely stalled).
DEFAULT_STALE_ALERT_DAYS = 10
SEARCH_MAX_THREADS = 1000
FETCH_WORKERS = 8
SHEET_HEADERS: List[str] = [
    "txn_date",
    "amount",
    "mode",
    "merchant_or_payee",
    "account_or_card",
    "reference_no",
    "subject",
    "message_id",
    "snippet",
    "synced_at",
    "tag",
    "original_amount",
    "currency",
]

# gog / Google OAuth failure markers. Keep network/DNS failures out of this
# list so only real auth problems fire a desktop notification.
_GOG_AUTH_MARKERS: Tuple[str, ...] = (
    "invalid_grant",
    "token has been expired or revoked",
    "token expired",
    "token revoked",
    "unauthorized",
    "unauthenticated",
    "not authenticated",
    "authentication required",
    "auth required",
    "access_denied",
    "access denied",
    "no credentials",
    "credentials not found",
    "login required",
    "re-authenticate",
    "reauthenticate",
    "refresh token",
)
# One Omarchy notification per process so a multi-call failure does not spam.
_gog_auth_notified = False

# Subjects/snippets that look transactional but never represent a real spend.
# These keep promotional and account-service mail out of the "failed to parse"
# alert stream so notifications stay signal, not ad noise.
NON_TXN_MARKERS: List[str] = [
    "otp", "one time password", "e-mandate", "emandate", "mandate",
    "pin change", "card usage settings", "secure usage tips",
    "relationship manager", "missed call", "statement", "e-statement",
    "minimum amount due", "total amount due", "bill generated", "due date",
    "pre-approved", "pre approved", "reward point", "rewards point",
    "offer", "voucher", "% off", "flat ", "cashback offer", "discount",
    "lucky", "congratulations", "personal loan", "loan offer",
    "limit increase", "upgrade your", "exclusive", "introducing",
    "registering", "registration", "successfully read",
    # ICICI service/noise mail that mentions the card but is not a spend.
    # Payee markers are the exact service-mail phrases so a real payment mail
    # ("...payment of Rs.X towards NAME...") is never suppressed.
    "declined", "usage control", "usage settings",
    "payee successfully", "payee has been", "payee list",
]

# ── Gmail label auto-tagging ─────────────────────────────────────────────────
# Every HDFC alert mail is labelled by money-direction, independent of whether
# it parses into a sheet row. Credit keywords are checked first so a refund that
# mentions "Credit Card" is still tagged credit, not debit.
LABEL_CREDIT = "Bank/Bank Credit"
LABEL_DEBIT = "Bank/Bank Debit"
CREDIT_KEYWORDS = ("credited", "refund", "reversal", "reversed", "cashback")
# "has been used" / "made an online" are ICICI-distinctive spend phrasings
# (card spend, and NEFT/IMPS/UPI account payments respectively).
DEBIT_KEYWORDS = (
    "debited", "spent", "purchase", "upi txn",
    "has been used", "made an online",
)

# ── Auto-categorisation rules ────────────────────────────────────────────────
# Each rule is (category, [keywords]).  First match wins (order matters).
CATEGORY_RULES: List[tuple] = [
    # Internal card-bill payment (you paying off the HDFC credit card from
    # your account) — not a real expense; kept first so it always wins.
    ("Credit Card Payment", [
        "credit card payment",
    ]),
    ("Food", [
        "zomato", "swiggy", "eatclub", "blinkit", "dominos", "pizza", "burger",
        "hotel", "restaurant", "navarasa", "udupi", "bhavan", "dharthi",
        "corner house", "sampoorna", "food", "bakery", "cafe", "coffee", "nabeel m",
        "indicafe", "grounded", "chai", "taco bell", "nagercoil catering",
        "nutberry", "paati veedu", "ristara", "samosaparty", "curefoods",
        "grub group", "my bake", "bistro", "lemon tree", "munchmart",
        "naidu garu", "discover food", "royal feast", "annalakshmi",
        "bae and chill", "boho", "lillys", "eatalios", "organic creamery",
        "t3 chat",
        "jas delicacies", "eternal limited", "ovenly", "tera bites",
        "tvk casual dine",
        "anirban hazra", "anirbanhazra",
        "sri matha vaibhava", "sri guru raghavendra", "mc donalds",
        "saurav ventures", "dotpe",
        "thayilpattiyin krishna pannai paal", "sugarcane juice",
        "aduthurai seetharama",
        "suraj lama momos", "nutcracker", "sandwizz",
    ]),
    ("Transport", [
        "redbus", "rapido", "uber", "ola", "metro", "bmtc", "bus",
        "fuel", "petro", "petroleum", "hpcl", "iocl", "bpcl",
        "filling station", "makemytrip", "balasubramanian auto",
        "roppen transport", "toll",
        "cmrl", "chennai metro",
    ]),
    ("Medical", [
        "medic", "venus medic", "krishna medic", "pharma", "hospital",
        "clinic", "apollo", "health",
    ]),
    ("Subscriptions", [
        "x corp", "claude.ai", "openai", "chatgpt", "google play",
        "google india digital", "google india service", "google cloud",
        "stripe-z.ai", "eversub", "soic", "raz*soic", "linkedin",
        "airtel", "jio", "netflix", "spotify", "amazon prime",
        "tamizkumaran", "corequest",
        "digitalocean.com", "render.com", "anomaly",
    ]),
    ("Rent", [
        "rentok", "eazyapp", "eazypg", "sandhya p g", "sandhya pg",
        "sandhyapg", "eqaro",
    ]),
    ("Investment", [
        "wint wealth", "wintwealth", "zerodha", "groww", "mutual fund",
        "association of mutual", "national institute of", "nism",
    ]),
    ("Entertainment", [
        "bookmyshow", "amoeba", "pvr", "inox",
        "deva__darts", "deva_darts",
        "eswar varun",
    ]),
    ("Fitness / Self Improvement", [
        "cult.fit", "cultfit", "cure.fit", "curefit",
        "gym", "fitness", "yoga", "decathlon",
        "udemy", "coursera", "skillshare",
        "techmash", "badminton",
    ]),
    ("Shopping", [
        "amazon", "flipkart", "myntra", "meesho", "reliance",
        "sri kumaran", "silks", "van heusen", "vishal mega",
        "maharaja mens", "merin shopping", "duty free", "lulu",
        "sobana", "alamelu", "kavithaa", "chandra agency",
        "sai enterprise", "skb agency", "smt agencies",
        "ranjith", "geetham", "veera siva", "lakshmi computer",
        "elayaraja", "reliance digital", "datosmind", "minetech",
        "vendolite", "dhanush store", "neels super",
        "brida home", "durga leather",
        "selvin store", "sgp shriiwisdom", "vm group", "asspl",
        "cred club", "vel enterprises", "elayaraaja electronics",
    ]),
    ("Groceries", [
        "kpn farm", "kpn ff", "thefarmer", "farm fresh",
        "sowbhagya", "sri jayadurga",
        "patel trading", "provission store", "provision store",
        "zepto marketplace", "pravin super store", "dhanusu store",
    ]),
    ("Fuel", [
        "aboorva glo", "srinivasa service", "platinum petro",
        "hanu vishvas filling", "medchal service statio",
        "mc agencies", "murugan agency", "lingammal ramaraju",
    ]),
    # One-off vehicle purchase (bike) — kept out of Personal Transfer.
    ("Vehicle", [
        "somasundaram",
    ]),
    # Reimbursable / business outflow — not personal consumption.
    ("Business", [
        "deepak prakash",
        "interakt", "nexmo", "name dot store",
    ]),
    ("Personal Transfer", [
        "veera020204", "vel murugan",
        "avneesh kumar", "jayanth srinivasan",
        "jeeva svithra", "avish vijay", "anirudh raman",
        "achyut narayan", "md sajjad", "nitheesh bharadwaj",
        "nadimpalli nitya", "shivani balasubra", "shivani narayan",
        "sairam b", "m prasanna venkat", "nithya r", "tarun b",
        "prince kumar", "ashish ram",
        "mr m deepak", "bharath k",
        "fidusachatesvit", "venkatesh r", "suriyamoorthi",
        "r aadithya", "abdul rahim", "nasurutheen",
    ]),
    ("Grooming", [
        "saloon", "salon", "just trim", "barber",
    ]),
    ("Travel", [
        "hosteller", "hostel", "oyo", "airbnb", "treebo", "fabhotels",
        "goibibo",
    ]),
    ("Misc", [
        "airplaza retail", "brokentusk", "lavanya enterprises",
        "mas forum", "victorious", "uidai",
    ]),
]

MONTHLY_BUDGET: Dict[str, float] = {
    "Food": 3500,
    "Shopping": 3000,
    "Transport": 1500,
    "Subscriptions": 800,
    "Medical": 500,
    "Entertainment": 500,
    "Groceries": 1000,
    "Fuel": 1500,
    "Rent": 13000,
    "Investment": 20000,
    "Personal Transfer": 5000,
    "Grooming": 500,
    "Travel": 2000,
    "Misc": 500,
}


def categorize_merchant(merchant: str, snippet: str = "") -> str:
    """Return a category tag for *merchant* using keyword rules."""
    text = f"{merchant} {snippet}".lower()
    for category, keywords in CATEGORY_RULES:
        if any(kw in text for kw in keywords):
            return category
    return ""


@dataclass
class Config:
    gog_account: Optional[str]
    spreadsheet_id: Optional[str]
    spreadsheet_title: str
    tab_name: str
    lookback_days: int
    search_buffer_days: int
    stale_alert_days: int
    state_file: Path
    unparsed_file: Path
    debug_unparsed_file: Path
    health_file: Path
    since: Optional[str]
    dry_run: bool
    google_cli: str = "gog"

    def run_google_cli(self, args: List[str]) -> Dict[str, Any]:
        return run_google_cli(args, self.gog_account, self.google_cli)


def load_dotenv(path: Path) -> None:
    if not path.exists():
        return

    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip()
        if not key:
            continue
        if key not in os.environ:
            os.environ[key] = value


def _is_gog_auth_error(text: str) -> bool:
    lowered = text.lower()
    return any(marker in lowered for marker in _GOG_AUTH_MARKERS)


def _ensure_session_dbus() -> None:
    """Point at the user session bus so notifications work from systemd/cron."""
    if os.environ.get("DBUS_SESSION_BUS_ADDRESS"):
        return
    bus = Path(f"/run/user/{os.getuid()}/bus")
    if bus.exists():
        os.environ["DBUS_SESSION_BUS_ADDRESS"] = f"unix:path={bus}"


def _find_omarchy_notification_send() -> Optional[str]:
    which = shutil.which("omarchy-notification-send")
    if which:
        return which
    candidates = [
        Path.home() / ".local/share/omarchy/bin/omarchy-notification-send",
        Path("/usr/local/bin/omarchy-notification-send"),
    ]
    for path in candidates:
        if path.is_file() and os.access(path, os.X_OK):
            return str(path)
    return None


def notify_gog_auth_issue(
    gog_account: Optional[str],
    detail: str,
    cli: str = "gog",
) -> None:
    """Send a desktop notification when the selected CLI reports an auth failure."""
    global _gog_auth_notified
    if _gog_auth_notified:
        return
    _gog_auth_notified = True

    account = gog_account or os.getenv("GOG_ACCOUNT") or "<account>"
    snippet = " ".join(detail.split())
    if len(snippet) > 180:
        snippet = snippet[:177] + "..."
    recovery = f"gog auth add {account}" if cli == "gog" else "gws auth login -s gmail,sheets"
    body = f"Gmail/Sheets OAuth needs re-auth. Run: {recovery}"
    if snippet:
        body = f"{body}\n{snippet}"

    _ensure_session_dbus()
    env = os.environ.copy()
    omarchy = _find_omarchy_notification_send()
    try:
        if omarchy:
            subprocess.run(
                [
                    omarchy,
                    "󰌾",
                    f"{cli} auth expired",
                    body,
                    "-u",
                    "critical",
                    "--app-name=HDFC Sync",
                    "--icon=dialog-error",
                ],
                env=env,
                capture_output=True,
                text=True,
                timeout=10,
                check=False,
            )
            return
        # Fallback when Omarchy tooling is not on PATH (still hits Mako).
        if shutil.which("notify-send"):
            subprocess.run(
                [
                    "notify-send",
                    "--urgency=critical",
                    "--icon=dialog-error",
                    "--app-name=HDFC Sync",
                    f"{cli} auth expired",
                    body,
                ],
                env=env,
                capture_output=True,
                text=True,
                timeout=10,
                check=False,
            )
    except (OSError, subprocess.SubprocessError):
        # Notification is best-effort; never mask the original gog error.
        pass


def run_gog(args: List[str], gog_account: Optional[str]) -> Dict[str, Any]:
    cmd = ["gog"]
    if gog_account:
        cmd.extend(["--account", gog_account])
    cmd.extend(args)
    cmd.append("--json")

    proc = subprocess.run(cmd, capture_output=True, text=True)
    if proc.returncode != 0:
        combined = f"{proc.stdout}\n{proc.stderr}"
        if _is_gog_auth_error(combined):
            notify_gog_auth_issue(gog_account, combined)
        raise RuntimeError(
            f"gog command failed: {' '.join(cmd)}\nstdout: {proc.stdout}\nstderr: {proc.stderr}"
        )

    if not proc.stdout.strip():
        return {}

    try:
        return json.loads(proc.stdout)
    except json.JSONDecodeError as exc:
        raise RuntimeError(
            f"Invalid JSON from gog: {exc}\nOutput: {proc.stdout}"
        ) from exc


def run_google_cli(
    args: List[str], gog_account: Optional[str], cli: str = "gog"
) -> Dict[str, Any]:
    """Select a Google CLI without changing the shared sync state or history."""
    validate_google_cli(cli)
    if cli == "gog":
        return run_gog(args, gog_account)
    try:
        return run_gws_operation(args)
    except RuntimeError as exc:
        if _is_gog_auth_error(str(exc)):
            notify_gog_auth_issue(None, str(exc), cli="gws")
        raise


def load_state(path: Path) -> Dict[str, Any]:
    if not path.exists():
        return {"processed_message_ids": []}

    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError:
        return {"processed_message_ids": []}


def save_state(path: Path, state: Dict[str, Any]) -> None:
    path.write_text(json.dumps(state, indent=2, sort_keys=True), encoding="utf-8")


def find_spreadsheet_id(payload: Any) -> Optional[str]:
    if isinstance(payload, dict):
        if "spreadsheetId" in payload and isinstance(payload["spreadsheetId"], str):
            return payload["spreadsheetId"]
        for value in payload.values():
            found = find_spreadsheet_id(value)
            if found:
                return found
    elif isinstance(payload, list):
        for item in payload:
            found = find_spreadsheet_id(item)
            if found:
                return found
    return None


def get_header(message: Dict[str, Any], name: str) -> str:
    headers = message.get("payload", {}).get("headers", [])
    for item in headers:
        if item.get("name", "").lower() == name.lower():
            return str(item.get("value", "")).strip()
    return ""


def as_float(amount_text: str) -> float:
    return float(amount_text.replace(",", "").strip())


def normalize_txn_date(value: str) -> str:
    raw = value.strip()
    # Gmail truncates snippets, so a cut-off time can leave a dangling
    # separator like "14 May, 2026 10:09:" — trim trailing colons/spaces.
    raw = raw.rstrip(": ")
    if not raw:
        return ""

    patterns = [
        ("%d-%m-%y", "%Y-%m-%d"),
        ("%d-%m-%Y", "%Y-%m-%d"),
        ("%d %b, %Y %H:%M:%S", "%Y-%m-%d %H:%M:%S"),
        ("%d %b %Y %H:%M:%S", "%Y-%m-%d %H:%M:%S"),
        ("%d %b, %Y %H:%M", "%Y-%m-%d %H:%M:%S"),
        ("%d %b %Y %H:%M", "%Y-%m-%d %H:%M:%S"),
        ("%d %b, %Y", "%Y-%m-%d"),
        ("%d %b %Y", "%Y-%m-%d"),
        # ICICI: "Jul 13, 2026 at 06:03:44" / "Jul 13, 2026 06:29 pm"
        ("%b %d, %Y %H:%M:%S", "%Y-%m-%d %H:%M:%S"),
        ("%b %d, %Y %I:%M %p", "%Y-%m-%d %H:%M:%S"),
        ("%b %d, %Y %H:%M", "%Y-%m-%d %H:%M:%S"),
        ("%b %d, %Y", "%Y-%m-%d"),
    ]

    for pattern, output_pattern in patterns:
        try:
            return datetime.strptime(raw, pattern).strftime(output_pattern)
        except ValueError:
            continue

    parsed_email_date = email.utils.parsedate_to_datetime(raw)
    if parsed_email_date:
        if parsed_email_date.tzinfo:
            parsed_email_date = parsed_email_date.astimezone(timezone.utc)
        return parsed_email_date.strftime("%Y-%m-%d %H:%M:%S")

    return raw


def to_sheet_txn_date(value: str) -> str:
    cleaned = value.strip()
    if not cleaned:
        return ""
    return f"'{cleaned}"


def latest_sheet_date(values: List[str]) -> Optional[datetime]:
    """Newest parseable date among raw sheet txn_date cells (col A)."""
    newest: Optional[datetime] = None
    for raw in values:
        cleaned = str(raw).lstrip("'").strip()[:10]
        try:
            dt = datetime.strptime(cleaned, "%Y-%m-%d")
        except ValueError:
            continue
        if newest is None or dt > newest:
            newest = dt
    return newest


def is_expense_candidate(
    subject: str, snippet: str, check_markers: bool = True
) -> bool:
    text = f"{subject} {snippet}".lower()

    if check_markers and any(marker in text for marker in NON_TXN_MARKERS):
        return False

    has_expense = any(word in text for word in DEBIT_KEYWORDS)
    has_income = any(word in text for word in CREDIT_KEYWORDS)
    return has_expense and not has_income


def classify_direction(subject: str, snippet: str) -> Optional[str]:
    """Tag an HDFC alert mail by money-direction for Gmail labelling.

    Credit is checked first so a refund mentioning "Credit Card" stays credit.
    Returns "credit", "debit", or None when neither set of keywords matches.
    """
    text = f"{subject} {snippet}".lower()
    if any(word in text for word in CREDIT_KEYWORDS):
        return "credit"
    if any(word in text for word in DEBIT_KEYWORDS):
        return "debit"
    return None


def unparsed_reason(subject: str, snippet: str) -> str:
    """Classify why an HDFC mail did not yield a transaction (for debugging)."""
    if is_expense_candidate(subject, snippet):
        return "expense_unparsed"
    text = f"{subject} {snippet}".lower()
    if any(marker in text for marker in NON_TXN_MARKERS):
        return "non_txn_marker"
    if any(word in text for word in CREDIT_KEYWORDS):
        return "income_or_reversal"
    return "no_expense_keyword"


def parse_hdfc_credit_card(subject: str, snippet: str) -> Optional[Dict[str, Any]]:
    text = f"{subject} {snippet}"

    amount_match = re.search(r"Rs\.?\s*([0-9,]+(?:\.[0-9]{1,2})?)", text, re.IGNORECASE)
    card_match = re.search(r"(?:ending\s+|\*\*)(\d{2,4})", text, re.IGNORECASE)
    merchant_match = re.search(
        r"\b(?:towards|at)\b\s+(.+?)\s+on\s+", snippet, re.IGNORECASE
    )
    date_match = re.search(
        r"on\s+([0-9]{1,2}\s+[A-Za-z]{3},\s*[0-9]{4})"
        r"(?:\s+at\s+([0-9]{1,2}:[0-9]{2}(?::[0-9]{2})?))?",
        snippet,
        re.IGNORECASE,
    )

    if not amount_match:
        return None

    if "credit card" not in text.lower():
        return None

    txn_date = ""
    if date_match:
        txn_date = date_match.group(1)
        if date_match.group(2):
            txn_date = f"{txn_date} {date_match.group(2)}"
        txn_date = normalize_txn_date(txn_date)

    return {
        "amount": as_float(amount_match.group(1)),
        "mode": "credit_card",
        "merchant_or_payee": merchant_match.group(1).strip() if merchant_match else "",
        "account_or_card": f"**{card_match.group(1)}" if card_match else "",
        "reference_no": "",
        "txn_date": txn_date,
    }


def parse_hdfc_upi(subject: str, snippet: str) -> Optional[Dict[str, Any]]:
    text = f"{subject} {snippet}".lower()
    if "upi" not in text and "vpa" not in text:
        return None

    # Matches both the legacy wording
    #   "Rs.X has been debited from account **8727 to VPA vpa NAME on DD-MM-YY"
    # and the current wording
    #   "Rs.X is debited from your account ending 8727 towards VPA vpa (NAME) on DD-MM-YY"
    main = re.search(
        r"Rs\.?\s*([0-9,]+(?:\.[0-9]{1,2})?)\s+"
        r"(?:has\s+been|is)\s+debited\s+from\s+(?:your\s+)?account\s+"
        r"(?:ending\s+)?\**\s*(\d{2,4})\s+"
        r"(?:to|towards)\s+VPA\s+(\S+)"
        r"(?:\s+\(([^)]+)\)|\s+([^(]+?))?"
        r"\s+on\s+([0-9]{2}-[0-9]{2}-[0-9]{2})",
        snippet,
        re.IGNORECASE,
    )
    if not main:
        return None

    ref_match = re.search(
        r"(?:reference\s+number\s+is|UTR\s*(?:number)?\s*is"
        r"|reference\s+no\.?\s*:?)\s*([A-Za-z0-9]+)",
        snippet,
        re.IGNORECASE,
    )

    entity = (main.group(4) or main.group(5) or "").strip()

    return {
        "amount": as_float(main.group(1)),
        "mode": "upi",
        "merchant_or_payee": entity if entity else main.group(3).strip(),
        "account_or_card": f"**{main.group(2)}",
        "reference_no": ref_match.group(1) if ref_match else "",
        "txn_date": normalize_txn_date(main.group(6)),
    }


def parse_icici_credit_card(
    subject: str, snippet: str
) -> Optional[Dict[str, Any]]:
    """Parse an ICICI credit-card spend alert.

    Example snippet:
      "Your ICICI Bank Credit Card XX7008 has been used for a transaction of
       INR 331.00 on Jul 13, 2026 at 06:03:44. Info: UPI-656082886461-Cafe Cof."
    """
    text = f"{subject} {snippet}"
    if "credit card" not in text.lower():
        return None
    if "declined" in text.lower():
        return None

    main = re.search(
        r"Credit Card\s+[Xx*]+(\d{2,4})\s+has been used for a transaction of\s+"
        r"([A-Z]{3}|Rs\.?)\s*([0-9,]+(?:\.[0-9]{1,2})?)\s+on\s+"
        r"([A-Za-z]{3}\s+\d{1,2},\s*\d{4})"
        r"(?:\s+at\s+([0-9:]+(?:\s*[apAP][mM])?))?",
        snippet,
        re.IGNORECASE,
    )
    if not main:
        return None

    info_match = re.search(
        r"Info:\s*(.+?)(?:\.\s+The Available|\.\s*$|$)", snippet, re.IGNORECASE
    )
    merchant = info_match.group(1).strip() if info_match else ""
    merchant = re.sub(r"^[A-Za-z]+-\d+-", "", merchant).strip()

    txn_date = main.group(4)
    if main.group(5):
        txn_date = f"{txn_date} {main.group(5).upper()}"
    currency = main.group(2).upper()
    if currency.startswith("RS"):
        currency = "INR"
    original_amount = as_float(main.group(3))

    return {
        "amount": original_amount if currency == "INR" else "",
        "original_amount": original_amount,
        "currency": currency,
        "mode": "credit_card",
        "merchant_or_payee": merchant,
        "account_or_card": f"XX{main.group(1)}",
        "reference_no": "",
        "txn_date": normalize_txn_date(txn_date),
    }


def parse_icici_account(subject: str, snippet: str) -> Optional[Dict[str, Any]]:
    """Parse an ICICI savings-account UPI/IMPS/NEFT payment alert.

    Example snippet:
      "You have made an online NEFT payment of Rs. 2000.00 towards KARNEESHKAR V
       on Jul 13, 2026 at 06:29 pm from your ICICI Bank Savings Account XXXX8904.
       The Transaction ID is 619418475643."
    """
    main = re.search(
        r"made an online\s+(\w+)\s+payment of\s+(?:INR|Rs\.?)\s*"
        r"([0-9,]+(?:\.[0-9]{1,2})?)\s+towards\s+(.+?)\s+on\s+"
        r"([A-Za-z]{3}\s+\d{1,2},\s*\d{4})"
        r"(?:\s+at\s+([0-9:]+(?:\s*[apAP][mM])?))?"
        r"\s+from\s+.*?Account\s+[Xx*]+(\d{2,4})",
        snippet,
        re.IGNORECASE,
    )
    if not main:
        return None

    ref_match = re.search(
        r"Transaction ID is\s*([A-Za-z0-9]+)", snippet, re.IGNORECASE
    )

    txn_date = main.group(4)
    if main.group(5):
        txn_date = f"{txn_date} {main.group(5).upper()}"

    return {
        "amount": as_float(main.group(2)),
        "mode": main.group(1).lower(),
        "merchant_or_payee": main.group(3).strip(),
        "account_or_card": f"XX{main.group(6)}",
        "reference_no": ref_match.group(1) if ref_match else "",
        "txn_date": normalize_txn_date(txn_date),
    }


@dataclass
class Bank:
    """A bank's Gmail senders, search terms, and ordered spend parsers."""

    name: str
    from_markers: Tuple[str, ...]
    search_senders: Tuple[str, ...]
    query_terms: Tuple[str, ...]
    parsers: Tuple[Callable[[str, str], Optional[Dict[str, Any]]], ...]


BANKS: List[Bank] = [
    Bank(
        name="hdfc",
        from_markers=("hdfcbank",),
        search_senders=(
            "alerts@hdfcbank.net",
            "alerts@hdfcbank.com",
            "alerts@hdfcbank.bank.in",
        ),
        query_terms=(
            '"Credit Card"', '"UPI txn"', "debited", "credited",
            "refund", "reversal", "transaction",
        ),
        parsers=(parse_hdfc_credit_card, parse_hdfc_upi),
    ),
    Bank(
        name="icici",
        from_markers=(
            "customernotification@icici.bank.in",
            "credit_cards@icici.bank.in",
        ),
        search_senders=(
            "customernotification@icici.bank.in",
            "credit_cards@icici.bank.in",
        ),
        query_terms=('"has been used"', "payment", "transaction"),
        parsers=(parse_icici_credit_card, parse_icici_account),
    ),
]


STRICT_PARSERS = frozenset({parse_hdfc_upi, parse_icici_credit_card, parse_icici_account})


def run_parsers(
    bank: Bank, subject: str, text: str, full_text: str
) -> Optional[Dict[str, Any]]:
    """Return the first parse of *text*, or None for non-expense mail.

    When only a NON_TXN_MARKERS word blocks the mail, the strict
    full-sentence parsers still run, so a marker word in the merchant name
    (for example "LUCKY TRADERS") cannot drop a real spend. Refund and
    credit wording still blocks every parser. In that marker case,
    *full_text* (snippet and body) must also have no credit wording, so a
    refund that quotes the original spend is not read as a spend.
    """
    if is_expense_candidate(subject, text):
        strict_only = False
    elif is_expense_candidate(
        subject, text, check_markers=False
    ) and not any(word in full_text.lower() for word in CREDIT_KEYWORDS):
        strict_only = True
    else:
        return None
    for parser in bank.parsers:
        if strict_only and parser not in STRICT_PARSERS:
            continue
        parsed = parser(subject, text)
        if parsed:
            return parsed
    return None


def find_bank(from_header: str) -> Optional[Bank]:
    """Return the Bank whose sender markers match *from_header*, else None."""
    lowered = from_header.lower()
    for bank in BANKS:
        if any(marker in lowered for marker in bank.from_markers):
            return bank
    return None


def parse_transaction(message: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    message_id = message.get("id", "")
    snippet = message.get("snippet", "")
    subject = get_header(message, "Subject")
    from_header = get_header(message, "From")

    bank = find_bank(from_header)
    if not bank:
        return None

    snippet_candidate = is_expense_candidate(subject, snippet, check_markers=False)
    body = gmail_body_text(message) or ""
    full_text = f"{snippet} {body}"
    parsed = run_parsers(bank, subject, snippet, full_text)
    if not parsed:
        if body:
            parsed = run_parsers(bank, subject, body, full_text)
            if parsed and not snippet_candidate:
                snippet = body
    if not parsed:
        return None

    parsed.setdefault("original_amount", parsed.get("amount", ""))
    parsed.setdefault("currency", "INR")
    parsed["message_id"] = message_id
    parsed["subject"] = subject
    parsed["snippet"] = snippet
    parsed["synced_at"] = datetime.now(timezone.utc).isoformat()

    if not parsed.get("txn_date"):
        parsed["txn_date"] = normalize_txn_date(get_header(message, "Date"))

    return parsed


def search_threads(
    config: Config, since: Optional[str] = None
) -> List[Dict[str, Any]]:
    window = (
        f"after:{since}" if since else f"newer_than:{config.lookback_days}d"
    )
    senders = " OR ".join(
        f"from:{s}" for bank in BANKS for s in bank.search_senders
    )
    terms: List[str] = []
    for bank in BANKS:
        for term in bank.query_terms:
            if term not in terms:
                terms.append(term)
    query = f"({senders}) ({' OR '.join(terms)}) {window}"
    payload = config.run_google_cli(
        ["gmail", "search", query, "--max", str(SEARCH_MAX_THREADS)]
    )
    threads = payload.get("threads") or []
    if len(threads) >= SEARCH_MAX_THREADS or payload.get("nextPageToken"):
        print(
            f"Warning: Gmail search hit the {SEARCH_MAX_THREADS}-thread cap; "
            "older mail in the window was not scanned. Use --since to backfill.",
            file=sys.stderr,
        )
    return threads


def get_thread_messages(config: Config, thread_id: str) -> List[Dict[str, Any]]:
    payload = config.run_google_cli(["gmail", "thread", "get", thread_id])
    return payload.get("thread", {}).get("messages", [])


def fetch_threads(
    config: Config, thread_ids: List[str]
) -> List[List[Dict[str, Any]]]:
    """Fetch thread messages concurrently; results keep the input order."""
    if len(thread_ids) < 2:
        return [get_thread_messages(config, tid) for tid in thread_ids]
    with ThreadPoolExecutor(max_workers=FETCH_WORKERS) as pool:
        return list(pool.map(lambda tid: get_thread_messages(config, tid), thread_ids))


def get_label_map(config: Config) -> Dict[str, str]:
    """Return a {label_name: label_id} map, or {} if the lookup fails.

    An empty map disables labelling for the run (idempotency check below treats
    every mail as already-labelled) while the rest of the sync continues.
    """
    try:
        payload = config.run_google_cli(["gmail", "labels", "list"])
    except RuntimeError as exc:
        print(f"  (label lookup failed, skipping auto-tag: {exc})", file=sys.stderr)
        return {}
    labels = payload.get("labels") if isinstance(payload, dict) else payload
    result: Dict[str, str] = {}
    for label in labels or []:
        name = label.get("name")
        lid = label.get("id")
        if name and lid:
            result[name] = lid
    return result


def apply_bank_label(
    config: Config,
    message: Dict[str, Any],
    label_map: Dict[str, str],
    counters: Counter,
) -> bool:
    """Add the Bank Credit/Debit Gmail label to one HDFC alert mail.

    Idempotent: skips mail that already carries the target label (via labelIds,
    no extra API call). A failed modify warns and continues — one bad mail must
    never abort the sync. Returns False when the mail still needs a label
    (missing target label or failed modify).
    """
    if not label_map:
        return True
    from_header = get_header(message, "From")
    if not find_bank(from_header):
        return True

    subject = get_header(message, "Subject")
    snippet = message.get("snippet", "")
    direction = classify_direction(subject, snippet)
    if not direction:
        return True

    target = LABEL_CREDIT if direction == "credit" else LABEL_DEBIT
    target_id = label_map.get(target)
    if not target_id:
        return False

    message_id = message.get("id")
    if not message_id:
        return True
    if target_id in message.get("labelIds", []):
        return True

    if config.dry_run:
        print(f"[LABEL {direction}] {message_id} | {subject[:70]}")
        counters[direction] += 1
        return True

    try:
        config.run_google_cli(
            ["gmail", "messages", "modify", message_id, "--add",
             target_id if config.google_cli == "gws" else target],
        )
    except RuntimeError as exc:
        print(f"  (label modify failed for {message_id}: {exc})", file=sys.stderr)
        return False
    counters[direction] += 1
    return True


def label_backfill(config: Config) -> int:
    """Stand-alone pass: label every HDFC alert mail in the window.

    No sheet or state writes — purely tags mail by direction. Honors --dry-run
    and --since (else falls back to the rolling lookback window).
    """
    label_map = get_label_map(config)
    if not label_map:
        print("No labels available; nothing to do.")
        return 1

    since = config.since.replace("-", "/") if config.since else None
    threads = search_threads(config, since=since)
    counters: Counter = Counter()
    scanned = 0
    thread_ids = [t["id"] for t in threads if t.get("id")]
    for messages in fetch_threads(config, thread_ids):
        for message in messages:
            if not find_bank(get_header(message, "From")):
                continue
            scanned += 1
            apply_bank_label(config, message, label_map, counters)

    window = since or f"newer_than:{config.lookback_days}d"
    print(
        f"Backfill window: {window} | Scanned bank mails: {scanned} | "
        f"Labelled credit: {counters['credit']}, debit: {counters['debit']}"
        f"{' (dry-run)' if config.dry_run else ''}"
    )
    return 0


def ensure_sheet(config: Config, state: Dict[str, Any]) -> str:
    spreadsheet_id = config.spreadsheet_id or state.get("spreadsheet_id")
    if spreadsheet_id:
        return spreadsheet_id

    if config.dry_run:
        return "DRY_RUN_SPREADSHEET_ID"

    created = config.run_google_cli(
        [
            "sheets", "create", config.spreadsheet_title,
            "--sheets", config.tab_name,
        ],
    )
    spreadsheet_id = find_spreadsheet_id(created)
    if not spreadsheet_id:
        raise RuntimeError(
            f"Could not determine spreadsheet ID from create response: {created}"
        )

    headers = [SHEET_HEADERS]

    config.run_google_cli(
        [
            "sheets", "update", spreadsheet_id, f"{config.tab_name}!A1:M1",
            "--values-json", json.dumps(headers), "--input", "USER_ENTERED",
        ],
    )

    state["spreadsheet_id"] = spreadsheet_id
    return spreadsheet_id


def resolve_tab_name(config: Config, spreadsheet_id: str) -> str:
    metadata = config.run_google_cli(["sheets", "metadata", spreadsheet_id])
    tabs = []
    for sheet in metadata.get("sheets", []):
        title = sheet.get("properties", {}).get("title")
        if isinstance(title, str) and title:
            tabs.append(title)

    if config.tab_name in tabs:
        return config.tab_name
    if tabs:
        return tabs[0]
    return config.tab_name


def ensure_header_row(
    config: Config, spreadsheet_id: str, tab_name: str, rows: List[List[str]]
) -> None:
    """Write the header row only when the sheet's first row differs from it.

    *rows* is updated in place, so later steps see the written header.
    """
    if rows and [str(cell).strip() for cell in rows[0]] == SHEET_HEADERS:
        return
    config.run_google_cli(
        [
            "sheets", "update", spreadsheet_id, f"{tab_name}!A1:M1",
            "--values-json", json.dumps([SHEET_HEADERS]), "--input", "USER_ENTERED",
        ],
    )
    if rows:
        rows[0] = list(SHEET_HEADERS)
    else:
        rows.append(list(SHEET_HEADERS))


def read_sheet_values(config: Config, spreadsheet_id: str, tab_name: str) -> List[List[str]]:
    """Read sheet history; abort on failure so deduplication cannot be bypassed."""
    payload = config.run_google_cli(
        ["sheets", "get", spreadsheet_id, f"{tab_name}!A:M"],
    )
    return payload.get("values", [])


TAGGING_TAB = "Tagging"


def read_tagging_tab(
    config: Config, spreadsheet_id: str
) -> Optional[List[List[str]]]:
    """Return Tagging rows, or None when the read fails."""
    try:
        payload = config.run_google_cli(
            ["sheets", "get", spreadsheet_id, f"{TAGGING_TAB}!A:E"],
        )
        return payload.get("values", [])
    except RuntimeError as exc:
        print(f"  (Tagging read failed, skipping tag sync: {exc})", file=sys.stderr)
        return None


def pull_tags_from_tagging(
    config: Config,
    spreadsheet_id: str,
    tab_name: str,
    sheet_rows: List[List[str]],
    tagging_rows: List[List[str]],
) -> int:
    """Apply user-edited tags from Tagging to the sheet (matched by message_id).

    Only column K is rewritten. *sheet_rows* is updated in place so later
    steps in the same run see the pulled tags without reading the sheet again.
    """
    user_tags: Dict[str, str] = {}
    for row in tagging_rows[1:]:
        if len(row) < 5:
            continue
        mid = row[4].strip()
        tag = row[3].strip()
        if mid and tag:
            user_tags[mid] = tag
    if not user_tags or len(sheet_rows) < 2:
        return 0

    updated = 0
    new_col_k: List[List[str]] = []
    for row in sheet_rows[1:]:
        while len(row) < 11:
            row.append("")
        mid = row[7].strip()
        existing_tag = row[10].strip()
        if mid in user_tags and user_tags[mid] != existing_tag:
            row[10] = user_tags[mid]
            updated += 1
        new_col_k.append([row[10].strip()])

    if updated and not config.dry_run:
        config.run_google_cli(
            [
                "sheets", "update", spreadsheet_id,
                f"{tab_name}!K2:K{len(sheet_rows)}",
                "--values-json", json.dumps(new_col_k),
                "--input", "USER_ENTERED",
            ],
        )
    return updated


def push_to_tagging(
    config: Config,
    spreadsheet_id: str,
    sheet_rows: List[List[str]],
    tagging_rows: List[List[str]],
) -> int:
    """Append sheet rows that aren't yet in Tagging (matched by message_id).

    Incremental: never clears Tagging, so manual tags and notes are kept.
    """
    existing_mids = {
        row[4].strip() for row in tagging_rows[1:] if len(row) >= 5 and row[4].strip()
    }
    new_rows: List[List[Any]] = []
    for row in sheet_rows[1:]:
        while len(row) < 11:
            row.append("")
        mid = str(row[7]).strip()
        if not mid or mid in existing_mids:
            continue
        date = str(row[0]).lstrip("'").strip()[:10]
        try:
            amount: Any = float(str(row[1]).replace(",", ""))
        except ValueError:
            amount = row[1]
        new_rows.append([date, row[3], amount, row[10], mid])

    if not new_rows:
        return 0
    if config.dry_run:
        return len(new_rows)

    try:
        config.run_google_cli(
            [
                "sheets", "append", spreadsheet_id, f"{TAGGING_TAB}!A1",
                "--values-json", json.dumps(new_rows),
                "--input", "USER_ENTERED",
            ],
        )
    except RuntimeError as exc:
        print(f"  (skipped Tagging append: {exc})", file=sys.stderr)
        return 0
    return len(new_rows)


def build_merchant_tag_map(rows: List[List[str]]) -> Dict[str, str]:
    """Return merchant -> most-used tag from existing sheet rows (skips header)."""
    merchant_tags: Dict[str, Counter] = {}
    for row in rows[1:]:  # skip header
        merchant = row[3].strip() if len(row) > 3 else ""
        tag = row[10].strip() if len(row) > 10 else ""
        if merchant and tag:
            merchant_tags.setdefault(merchant, Counter())[tag] += 1
    return {m: c.most_common(1)[0][0] for m, c in merchant_tags.items()}


def write_transactions(
    config: Config,
    spreadsheet_id: str,
    tab_name: str,
    new_transactions: List[Dict[str, Any]],
    existing_rows: List[List[str]],
) -> List[List[Any]]:
    """Append new transactions to the sheet and return the appended rows."""
    new_rows = []
    for t in new_transactions:
        new_rows.append(
            [
                to_sheet_txn_date(t.get("txn_date", "")),
                t.get("amount", ""),
                t.get("mode", ""),
                t.get("merchant_or_payee", ""),
                t.get("account_or_card", ""),
                t.get("reference_no", ""),
                t.get("subject", ""),
                t.get("message_id", ""),
                t.get("snippet", ""),
                t.get("synced_at", ""),
                t.get("tag", ""),
                t.get("original_amount", t.get("amount", "")),
                t.get("currency", "INR"),
            ]
        )

    if config.dry_run:
        print(json.dumps(new_rows, indent=2))
        return new_rows
    if not new_rows:
        return new_rows

    config.run_google_cli(
        [
            "sheets", "append", spreadsheet_id,
            f"{tab_name}!A1:M1",
            "--values-json", json.dumps(new_rows),
            "--input", "USER_ENTERED",
        ],
    )
    return new_rows


def retag_sheet(config: Config, force: bool = False) -> int:
    """Re-categorise rows in the sheet using the rules engine.

    When force=True, overwrites existing tags too (not just blank ones).
    """
    state = load_state(config.state_file)
    spreadsheet_id = config.spreadsheet_id or state.get("spreadsheet_id")
    if not spreadsheet_id:
        print("No spreadsheet ID configured.", file=sys.stderr)
        return 1

    tab_name = resolve_tab_name(config, spreadsheet_id)
    rows = read_sheet_values(config, spreadsheet_id, tab_name)
    retag_rows(config, spreadsheet_id, tab_name, rows, force)
    return 0


def retag_rows(
    config: Config,
    spreadsheet_id: str,
    tab_name: str,
    rows: List[List[Any]],
    force: bool = False,
) -> int:
    """Re-categorise *rows* in place and write changed tags to column K."""
    if len(rows) < 2:
        print("Sheet has no data rows.")
        return 0

    updated = 0
    new_col_k: List[List[str]] = []
    for row in rows[1:]:
        merchant = row[3].strip() if len(row) > 3 else ""
        snippet = row[8].strip() if len(row) > 8 else ""
        existing_tag = row[10].strip() if len(row) > 10 else ""
        if existing_tag and not force:
            new_col_k.append([existing_tag])
            continue
        new_tag = categorize_merchant(merchant, snippet)
        if new_tag and new_tag != existing_tag:
            while len(row) < 11:
                row.append("")
            row[10] = new_tag
            new_col_k.append([new_tag])
            updated += 1
        else:
            new_col_k.append([existing_tag])

    if updated and not config.dry_run:
        config.run_google_cli(
            [
                "sheets", "update", spreadsheet_id,
                f"{tab_name}!K2:K{len(rows)}",
                "--values-json", json.dumps(new_col_k),
                "--input", "USER_ENTERED",
            ],
        )

    print(f"Re-tagged {updated} rows (of {len(rows) - 1} total).")
    return updated


def scan_unparsed(config: Config) -> int:
    """Scan the lookback window and dump every unparsed HDFC mail.

    Ignores processed state and never touches the sheet/state — purely a
    debugging aid to inspect parser gaps.
    """
    debug: Dict[str, Any] = {}
    if config.debug_unparsed_file.exists():
        try:
            loaded = json.loads(
                config.debug_unparsed_file.read_text(encoding="utf-8")
            )
            if isinstance(loaded, dict):
                debug = loaded
        except json.JSONDecodeError:
            debug = {}

    threads = search_threads(config)
    scanned = 0
    reasons: Counter = Counter()
    thread_ids = [t["id"] for t in threads if t.get("id")]
    for messages in fetch_threads(config, thread_ids):
        for message in messages:
            message_id = message.get("id")
            if not message_id:
                continue
            from_h = get_header(message, "From")
            if not find_bank(from_h):
                continue
            scanned += 1
            if parse_transaction(message):
                continue
            subject = get_header(message, "Subject")
            snippet = message.get("snippet", "")
            reason = unparsed_reason(subject, snippet)
            reasons[reason] += 1
            debug[message_id] = {
                "message_id": message_id,
                "from": from_h,
                "subject": subject,
                "snippet": snippet,
                "date": normalize_txn_date(get_header(message, "Date")),
                "reason": reason,
                "last_seen": datetime.now(timezone.utc).isoformat(),
            }

    if len(debug) > 5000:
        debug = {k: debug[k] for k in list(debug)[-5000:]}
    config.debug_unparsed_file.write_text(
        json.dumps(debug, indent=2, sort_keys=True), encoding="utf-8"
    )

    print(
        f"Scanned {scanned} HDFC mails | unparsed logged: {len(debug)} "
        f"({dict(reasons)}) | file: {config.debug_unparsed_file}"
    )
    return 0


def generate_report(config: Config) -> int:
    """Read the sheet and print a monthly spending report with budget comparison."""
    state = load_state(config.state_file)
    spreadsheet_id = config.spreadsheet_id or state.get("spreadsheet_id")
    if not spreadsheet_id:
        print("No spreadsheet ID configured.", file=sys.stderr)
        return 1

    tab_name = resolve_tab_name(config, spreadsheet_id)
    print_report(read_sheet_values(config, spreadsheet_id, tab_name))
    return 0


def print_report(rows: List[List[Any]]) -> None:
    """Print a monthly spending report with budget comparison for *rows*."""
    if len(rows) < 2:
        print("Sheet has no data rows.")
        return

    # Parse rows into structured data
    monthly: Dict[str, Dict[str, float]] = {}  # "2026-01" -> {"Food": 1234, ...}
    category_totals: Dict[str, float] = {}
    untagged_count = 0
    total_spend = 0.0

    for row in rows[1:]:
        raw_date = str(row[0]).lstrip("'").strip() if row else ""
        try:
            amount = float(str(row[1]).replace(",", "")) if len(row) > 1 else 0.0
        except ValueError:
            continue
        tag = row[10].strip() if len(row) > 10 else ""
        merchant = row[3].strip() if len(row) > 3 else ""

        if not tag:
            snippet = row[8].strip() if len(row) > 8 else ""
            tag = categorize_merchant(merchant, snippet)
        if not tag:
            tag = "Uncategorized"
            untagged_count += 1

        # Extract month key from date (handles "2026-01-15", "2026-01-15 10:30:00")
        month_key = raw_date[:7] if len(raw_date) >= 7 else "unknown"

        monthly.setdefault(month_key, {})
        monthly[month_key][tag] = monthly[month_key].get(tag, 0) + amount
        category_totals[tag] = category_totals.get(tag, 0) + amount
        total_spend += amount

    months_sorted = sorted(monthly.keys())
    num_months = max(len(months_sorted), 1)
    all_cats = sorted(category_totals.keys(), key=lambda c: -category_totals[c])

    # ── Overall summary ──────────────────────────────────────────────────────
    print("=" * 80)
    print(f"  EXPENSE REPORT  |  {months_sorted[0] if months_sorted else '?'} to {months_sorted[-1] if months_sorted else '?'}  |  {len(rows)-1} transactions")
    print("=" * 80)

    print(f"\n{'Category':<22} {'Total':>10} {'Monthly Avg':>12} {'Budget':>8} {'Status':>10}")
    print(f"{'─'*22} {'─'*10} {'─'*12} {'─'*8} {'─'*10}")

    for cat in all_cats:
        total = category_totals[cat]
        avg = total / num_months
        budget = MONTHLY_BUDGET.get(cat, 0)
        if budget:
            pct = avg / budget * 100
            status = f"{pct:.0f}%" if pct <= 100 else f"OVER {pct:.0f}%"
        else:
            status = "no budget"
        print(f"{cat:<22} {total:>10,.0f} {avg:>12,.0f} {budget:>8,.0f} {status:>10}")

    print(f"{'─'*22} {'─'*10} {'─'*12}")
    print(f"{'TOTAL':<22} {total_spend:>10,.0f} {total_spend/num_months:>12,.0f}")
    if untagged_count:
        print(f"\n  ({untagged_count} transactions uncategorized — run --retag to fix)")

    # ── Month-by-month ───────────────────────────────────────────────────────
    print(f"\n{'─'*80}")
    print("MONTH-BY-MONTH BREAKDOWN")
    print(f"{'─'*80}")

    # Header row
    top_cats = all_cats[:8]  # show top 8 categories in the grid
    header = f"{'Month':<10}"
    for cat in top_cats:
        header += f" {cat[:9]:>9}"
    header += f" {'TOTAL':>9}"
    print(header)
    print(f"{'─'*10}" + f" {'─'*9}" * (len(top_cats) + 1))

    for month in months_sorted:
        line = f"{month:<10}"
        month_total = 0.0
        for cat in top_cats:
            val = monthly[month].get(cat, 0)
            month_total += val
            line += f" {val:>9,.0f}"
        # Add remaining categories to total
        for cat in all_cats:
            if cat not in top_cats:
                month_total += monthly[month].get(cat, 0)
        line += f" {month_total:>9,.0f}"
        print(line)

    # ── Budget alerts ────────────────────────────────────────────────────────
    latest_month = months_sorted[-1] if months_sorted else None
    if latest_month and latest_month in monthly:
        print(f"\n{'─'*80}")
        print(f"BUDGET ALERTS — {latest_month}")
        print(f"{'─'*80}")
        alerts = []
        for cat, spent in sorted(monthly[latest_month].items(), key=lambda x: -x[1]):
            budget = MONTHLY_BUDGET.get(cat, 0)
            if budget and spent > budget:
                over = spent - budget
                alerts.append((cat, spent, budget, over))

        if alerts:
            for cat, spent, budget, over in alerts:
                bar_len = min(int(spent / budget * 20), 40)
                bar = "█" * min(20, bar_len) + "▓" * max(0, bar_len - 20)
                print(f"  {cat:<20} {bar} {spent:>8,.0f} / {budget:>6,.0f}  (+{over:,.0f} over)")
        else:
            print("  All categories within budget!")


def build_config(args: argparse.Namespace) -> Config:
    load_dotenv(Path(".env").resolve())
    state_path = (
        Path(os.getenv("STATE_FILE", DEFAULT_STATE_FILE)).expanduser().resolve()
    )
    unparsed_path = (
        Path(os.getenv("UNPARSED_FILE", DEFAULT_UNPARSED_FILE))
        .expanduser()
        .resolve()
    )
    debug_unparsed_path = (
        Path(os.getenv("DEBUG_UNPARSED_FILE", DEFAULT_DEBUG_UNPARSED_FILE))
        .expanduser()
        .resolve()
    )
    health_path = (
        Path(os.getenv("HEALTH_FILE", DEFAULT_HEALTH_FILE)).expanduser().resolve()
    )
    return Config(
        gog_account=os.getenv("GOG_ACCOUNT") or None,
        spreadsheet_id=os.getenv("SPREADSHEET_ID") or None,
        spreadsheet_title=os.getenv("SPREADSHEET_TITLE", "HDFC Expenses"),
        tab_name=os.getenv("TRANSACTIONS_TAB", DEFAULT_TAB),
        lookback_days=int(os.getenv("LOOKBACK_DAYS", str(DEFAULT_LOOKBACK_DAYS))),
        search_buffer_days=int(
            os.getenv("SEARCH_BUFFER_DAYS", str(DEFAULT_SEARCH_BUFFER_DAYS))
        ),
        stale_alert_days=int(
            os.getenv("STALE_ALERT_DAYS", str(DEFAULT_STALE_ALERT_DAYS))
        ),
        state_file=state_path,
        unparsed_file=unparsed_path,
        debug_unparsed_file=debug_unparsed_path,
        health_file=health_path,
        since=getattr(args, "since", None) or None,
        dry_run=args.dry_run,
        google_cli=validate_google_cli(
            getattr(args, "cli", None) or os.getenv("GOOGLE_CLI", "gog")
        ),
    )


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Sync HDFC expenses from Gmail to Google Sheets"
    )
    parser.add_argument(
        "--dry-run", action="store_true", help="Print parsed rows without writing"
    )
    parser.add_argument(
        "--debug", action="store_true", help="Print per-message parse details"
    )
    parser.add_argument(
        "--since", metavar="YYYY-MM-DD",
        help="One-off backfill: search HDFC mail on/after this date instead "
        "of the rolling lookback window. Dedupes against state and sheet.",
    )
    parser.add_argument(
        "--report", action="store_true",
        help="Print monthly spending report from the sheet (no sync)",
    )
    parser.add_argument(
        "--retag", action="store_true",
        help="Re-categorise untagged rows in the sheet using rules engine",
    )
    parser.add_argument(
        "--force-retag", action="store_true",
        help="Re-categorise ALL rows (including already-tagged) using rules engine",
    )
    parser.add_argument(
        "--scan-unparsed", action="store_true",
        help="Scan the lookback window (ignoring processed state) and write "
        "every unparsed HDFC mail to the debug file. No sheet/state writes.",
    )
    parser.add_argument(
        "--label-backfill", action="store_true",
        help="Tag every HDFC alert mail in the window with the Bank Credit/"
        "Debit Gmail label (skips already-labelled mail). No sheet/state writes. "
        "Honors --since and --dry-run.",
    )
    parser.add_argument(
        "--reprocess", action="store_true",
        help="Ignore the local processed-mail cache and re-parse every mail in "
        "the search window that is not in the sheet. Use with --since after a "
        "parser fix.",
    )
    parser.add_argument(
        "--full", action="store_true",
        help="After syncing, retag, print the report, and export dashboard data "
        "in the same process, reusing the sheet rows already read.",
    )
    parser.add_argument(
        "--cli", choices=["gog", "gws"],
        help="Google CLI to use (default: GOOGLE_CLI or gog)",
    )
    args = parser.parse_args()

    config = build_config(args)

    if args.scan_unparsed:
        return scan_unparsed(config)
    if args.label_backfill:
        return label_backfill(config)
    if args.report:
        return generate_report(config)
    if args.retag:
        return retag_sheet(config)
    if args.force_retag:
        return retag_sheet(config, force=True)
    state = load_state(config.state_file)
    # --reprocess re-checks every mail in the window that is not in the
    # sheet, so a parser fix can recover mail that an older run skipped.
    # Dedup then relies on the sheet IDs only (added below).
    processed_ids = (
        set() if args.reprocess else set(state.get("processed_message_ids", []))
    )
    notified_unparsed = set(state.get("notified_unparsed_ids", []))
    retry_ids = set(state.get("retry_message_ids", []))
    newly_seen_ids: set[str] = set()
    new_unparsed: List[Dict[str, Any]] = []

    # Decide the Gmail search floor. An explicit --since wins (manual
    # backfill). Otherwise anchor to the last successful run minus a buffer
    # so a stalled/sparse sync recovers instead of letting mail age out of
    # the rolling lookback window. First ever run falls back to lookback.
    if config.since:
        search_since = config.since.replace("-", "/")
    else:
        last_run = state.get("last_run_date")
        if last_run:
            try:
                floor = datetime.strptime(last_run, "%Y-%m-%d").date() - timedelta(
                    days=config.search_buffer_days
                )
                search_since = floor.strftime("%Y/%m/%d")
            except ValueError:
                search_since = None
        else:
            search_since = None

    unparsed_debug: Dict[str, Any] = {}
    if config.debug_unparsed_file.exists():
        try:
            loaded = json.loads(
                config.debug_unparsed_file.read_text(encoding="utf-8")
            )
            if isinstance(loaded, dict):
                unparsed_debug = loaded
        except json.JSONDecodeError:
            unparsed_debug = {}

    # Resolve sheet first so we can dedup against existing rows (state file
    # is a cache, sheet is source-of-truth — survives state-file deletion).
    spreadsheet_id = ensure_sheet(config, state)
    tab_name = config.tab_name
    existing_rows: List[List[str]] = []
    tagging_rows: Optional[List[List[str]]] = None
    pulled_count = 0
    if spreadsheet_id != "DRY_RUN_SPREADSHEET_ID":
        tab_name = resolve_tab_name(config, spreadsheet_id)
        existing_rows = read_sheet_values(config, spreadsheet_id, tab_name)
        if not config.dry_run:
            ensure_header_row(config, spreadsheet_id, tab_name, existing_rows)
            tagging_rows = read_tagging_tab(config, spreadsheet_id)
            if tagging_rows is not None:
                pulled_count = pull_tags_from_tagging(
                    config, spreadsheet_id, tab_name, existing_rows, tagging_rows
                )
        if args.full:
            # Retag next to the read, so the column K write cannot land on
            # rows that moved while Gmail was fetched.
            retag_rows(config, spreadsheet_id, tab_name, existing_rows)
        for row in existing_rows[1:]:
            if len(row) > 7 and row[7].strip():
                processed_ids.add(row[7].strip())

    for mid, item in unparsed_debug.items():
        if item.get("reason") == "expense_unparsed" and mid not in processed_ids:
            retry_ids.add(mid)

    label_map = get_label_map(config)
    label_counts: Counter = Counter()

    threads = search_threads(config, since=search_since)
    known_history: Dict[str, str] = state.get("thread_history_ids", {})
    thread_history: Dict[str, str] = {}
    to_fetch: List[str] = []
    skipped_unchanged = 0
    for thread in threads:
        thread_id = thread.get("id")
        if not thread_id:
            continue
        # gws search returns historyId; gog does not, so gog refetches all.
        history_id = str(thread.get("historyId") or "")
        if history_id:
            thread_history[thread_id] = history_id
        if (
            not args.reprocess
            and history_id
            and known_history.get(thread_id) == history_id
        ):
            skipped_unchanged += 1
            continue
        to_fetch.append(thread_id)
    thread_ids = {thread.get("id") for thread in threads}
    for mid in sorted(retry_ids - processed_ids):
        payload = config.run_google_cli(["gmail", "get", mid, "--format", "full"])
        message = payload.get("message", payload)
        thread_id = message.get("threadId")
        if not thread_id:
            raise RuntimeError(f"Gmail retry missing thread ID: {mid}")
        if thread_id not in thread_ids:
            threads.append({"id": thread_id})
            thread_ids.add(thread_id)
        if thread_id not in to_fetch:
            to_fetch.append(thread_id)
    transactions: List[Dict[str, Any]] = []
    settled_threads: set[str] = set()

    for thread_id, messages in zip(to_fetch, fetch_threads(config, to_fetch)):
        settled = bool(label_map)
        for message in messages:
            message_id = message.get("id")
            if not message_id:
                continue

            # Label by direction before the processed-id skip so already-synced
            # mail still gets tagged (idempotent — skips mail already labelled).
            if not apply_bank_label(config, message, label_map, label_counts):
                settled = False

            if message_id in processed_ids or message_id in newly_seen_ids:
                if args.debug:
                    print(f"[SKIP already-processed] {message_id}")
                continue

            subject = get_header(message, "Subject")
            from_h = get_header(message, "From")
            snippet = message.get("snippet", "")
            parsed = parse_transaction(message)
            if parsed:
                retry_ids.discard(message_id)
                unparsed_debug.pop(message_id, None)
                newly_seen_ids.add(message_id)
                transactions.append(parsed)
                if args.debug:
                    print(f"[PARSED] {message_id} | {parsed.get('mode')} | Rs.{parsed.get('amount')} | {parsed.get('merchant_or_payee')}")
                continue

            if not find_bank(from_h):
                newly_seen_ids.add(message_id)
                if args.debug:
                    print(f"[SKIPPED non-bank] {message_id} from={from_h[:60]}")
                continue

            # Every HDFC mail we could not turn into a transaction is logged
            # to the debug file (deduped by id) so parser gaps can be
            # inspected later.
            reason = unparsed_reason(subject, snippet)
            unparsed_debug[message_id] = {
                "message_id": message_id,
                "from": from_h,
                "subject": subject,
                "snippet": snippet,
                "date": normalize_txn_date(get_header(message, "Date")),
                "reason": reason,
                "last_seen": datetime.now(timezone.utc).isoformat(),
            }

            if reason == "expense_unparsed":
                settled = False
                retry_ids.add(message_id)
                # Looks like a spend but no rule matched — likely an HDFC
                # wording change. Leave it unprocessed so a future parser
                # fix can still pick it up, and alert once.
                if message_id not in notified_unparsed:
                    notified_unparsed.add(message_id)
                    new_unparsed.append(
                        {
                            "message_id": message_id,
                            "subject": subject,
                            "snippet": snippet,
                            "date": normalize_txn_date(
                                get_header(message, "Date")
                            ),
                        }
                    )
                if args.debug:
                    print(f"[UNPARSED-EXPENSE] {message_id} | {subject[:70]}")
            else:
                newly_seen_ids.add(message_id)
                if args.debug:
                    print(f"[SKIPPED {reason}] {message_id}")
                    print(f"  subj={subject[:80]}")
                    print(f"  snippet={snippet[:120]}")
        if settled:
            settled_threads.add(thread_id)

    merchant_tag_map = build_merchant_tag_map(existing_rows)
    for txn in transactions:
        merchant = txn.get("merchant_or_payee", "")
        tag = merchant_tag_map.get(merchant, "")
        if not tag:
            tag = categorize_merchant(merchant, txn.get("snippet", ""))
        txn["tag"] = tag

    new_rows = write_transactions(
        config, spreadsheet_id, tab_name, transactions, existing_rows
    )

    pushed_count = 0
    if not config.dry_run and tagging_rows is not None:
        pushed_count = push_to_tagging(
            config,
            spreadsheet_id,
            existing_rows + [[str(cell) for cell in row] for row in new_rows],
            tagging_rows,
        )

    if not config.dry_run:
        processed_ids.update(newly_seen_ids)
        if args.reprocess:
            processed_ids.update(
                set(state.get("processed_message_ids", [])) - retry_ids
            )
        state["retry_message_ids"] = sorted(retry_ids - processed_ids)
        state["processed_message_ids"] = sorted(processed_ids)[-20000:]
        state["notified_unparsed_ids"] = sorted(notified_unparsed)[-5000:]
        state["last_run_date"] = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        state["thread_history_ids"] = {
            tid: hid
            for tid, hid in thread_history.items()
            if tid in settled_threads
            or (tid not in to_fetch and known_history.get(tid) == hid)
        }
        if spreadsheet_id and spreadsheet_id != "DRY_RUN_SPREADSHEET_ID":
            state["spreadsheet_id"] = spreadsheet_id
        save_state(config.state_file, state)
        config.unparsed_file.write_text(
            json.dumps(new_unparsed, indent=2), encoding="utf-8"
        )
        if len(unparsed_debug) > 5000:
            keep = list(unparsed_debug)[-5000:]
            unparsed_debug = {k: unparsed_debug[k] for k in keep}
        config.debug_unparsed_file.write_text(
            json.dumps(unparsed_debug, indent=2, sort_keys=True),
            encoding="utf-8",
        )

        # Stale-sync health: newest transaction across the sheet snapshot
        # plus anything written this run. If it is older than the threshold
        # the wrapper raises a desktop alert (the user spends >=1/10 days).
        candidate_dates = [r[0] for r in existing_rows[1:] if r]
        candidate_dates += [t.get("txn_date", "") for t in transactions]
        newest = latest_sheet_date(candidate_dates)
        days_stale = (
            (datetime.now(timezone.utc).replace(tzinfo=None) - newest).days
            if newest
            else None
        )
        config.health_file.write_text(
            json.dumps(
                {
                    "newest_txn_date": newest.strftime("%Y-%m-%d")
                    if newest
                    else None,
                    "days_stale": days_stale,
                    "threshold_days": config.stale_alert_days,
                    "stale": days_stale is not None
                    and days_stale > config.stale_alert_days,
                    "checked_at": datetime.now(timezone.utc).isoformat(),
                },
                indent=2,
            ),
            encoding="utf-8",
        )

    print(
        f"Search since: {search_since or f'newer_than:{config.lookback_days}d'} | "
        f"Scanned threads: {len(threads)} (fetched {len(to_fetch)}, "
        f"unchanged {skipped_unchanged}) | Parsed new expenses: {len(transactions)} | "
        f"Unparsed expense candidates: {len(new_unparsed)} | "
        f"Unparsed bank mails logged: {len(unparsed_debug)} | "
        f"Labelled credit: {label_counts['credit']}, debit: {label_counts['debit']} | "
        f"Tagging: pulled {pulled_count} edits, pushed {pushed_count} rows | "
        f"Spreadsheet: {spreadsheet_id} | Tab: {tab_name}"
    )

    if args.full and spreadsheet_id != "DRY_RUN_SPREADSHEET_ID":
        # Report and export from the same snapshot plus the appended rows.
        from export_dashboard_data import export_rows

        rows = existing_rows + [[str(cell) for cell in row] for row in new_rows]
        print_report(rows)
        if not config.dry_run:
            return export_rows(rows)
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:
        print(f"Error: {exc}", file=sys.stderr)
        raise SystemExit(1)

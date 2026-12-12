"""Marker-word merchants, single sheet read, thread skip, and parallel fetch."""

import argparse
import sys
import threading

import pytest

import sync_hdfc_expenses as sync

ICICI = "Credit Cards <credit_cards@icici.bank.in>"
HDFC = "HDFC Bank InstaAlerts <alerts@hdfcbank.net>"


def mail(mid, sender, subject, snippet):
    return {
        "id": mid,
        "snippet": snippet,
        "payload": {
            "headers": [
                {"name": "From", "value": sender},
                {"name": "Subject", "value": subject},
            ]
        },
    }


def test_marker_word_in_merchant_still_parses():
    txn = sync.parse_transaction(
        mail(
            "lucky",
            ICICI,
            "Transaction alert for your ICICI Bank Credit Card",
            "Your ICICI Bank Credit Card XX7008 has been used for a transaction "
            "of INR 250.00 on Nov 02, 2026 at 13:10:11. Info: LUCKY TRADERS.",
        )
    )
    assert txn["amount"] == 250
    assert txn["merchant_or_payee"] == "LUCKY TRADERS"


@pytest.mark.parametrize(
    "subject,snippet",
    [
        ("OTP for transaction", "OTP 123456 for transaction of Rs 500 on HDFC Bank Credit Card"),
        ("Credit Card statement", "Your HDFC Bank Credit Card statement: Rs 5000 due on 10-12-26"),
    ],
)
def test_marker_mail_still_skipped(subject, snippet):
    assert sync.parse_transaction(mail("m", HDFC, subject, snippet)) is None


def test_refund_quoting_marker_merchant_is_not_a_spend():
    assert (
        sync.parse_transaction(
            mail(
                "refund",
                ICICI,
                "Refund processed on your ICICI Bank Credit Card",
                "A refund has been processed for your transaction: Your ICICI Bank "
                "Credit Card XX7008 has been used for a transaction of INR 250.00 "
                "on Nov 02, 2026 at 13:10:11. Info: LUCKY TRADERS.",
            )
        )
        is None
    )


def test_refund_wording_only_in_body_blocks_marker_spend():
    import base64

    message = mail(
        "refund2",
        ICICI,
        "ICICI Bank Credit Card alert",
        "Your ICICI Bank Credit Card XX7008 has been used for a transaction of "
        "INR 250.00 on Nov 02, 2026 at 13:10:11. Info: LUCKY TRADERS.",
    )
    body = "This transaction has been reversed and the refund is processed."
    message["payload"]["mimeType"] = "text/plain"
    message["payload"]["body"] = {
        "data": base64.urlsafe_b64encode(body.encode()).decode()
    }
    assert sync.parse_transaction(message) is None


def test_header_written_only_when_missing(config_and_calls):
    config, calls = config_and_calls
    sync.ensure_header_row(config, "s", "T", [list(sync.SHEET_HEADERS)])
    assert calls == []
    sync.ensure_header_row(config, "s", "T", [sync.SHEET_HEADERS[:11]])
    assert calls[0][:2] == ["sheets", "update"]
    blank = []
    sync.ensure_header_row(config, "s", "T", blank)
    assert blank == [sync.SHEET_HEADERS]


def test_fetch_threads_keeps_order_and_runs_in_parallel(config_and_calls, monkeypatch):
    config, _ = config_and_calls
    barrier = threading.Barrier(sync.FETCH_WORKERS, timeout=5)

    def fetch(cfg, tid):
        barrier.wait()  # Breaks (and raises) unless all workers overlap.
        return [{"id": tid}]

    monkeypatch.setattr(sync, "get_thread_messages", fetch)
    ids = [f"t{i}" for i in range(sync.FETCH_WORKERS * 2)]
    out = sync.fetch_threads(config, ids)
    assert [m[0]["id"] for m in out] == ids


@pytest.fixture
def config_and_calls(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    for key in ("GOOGLE_CLI", "STATE_FILE", "SPREADSHEET_ID", "GOG_ACCOUNT"):
        monkeypatch.delenv(key, raising=False)
    calls = []
    monkeypatch.setattr(
        sync, "run_google_cli", lambda args, account, cli: calls.append(args) or {}
    )
    return sync.build_config(argparse.Namespace(dry_run=False, cli="gws")), calls


def fake_backend(rows, threads, messages):
    calls = []

    def runner(args, account, cli):
        calls.append(args)
        if args[:2] == ["sheets", "metadata"]:
            return {"sheets": [{"properties": {"title": "Transactions"}}]}
        if args[:2] == ["sheets", "get"]:
            if args[3].startswith("Transactions!"):
                return {"values": rows}
            return {"values": [["date", "merchant", "amount", "tag", "message_id"]]}
        if args[:2] == ["gmail", "search"]:
            return {"threads": threads}
        if args[:3] == ["gmail", "thread", "get"]:
            return {"thread": {"messages": messages.get(args[3], [])}}
        return {}

    return runner, calls


def test_full_run_reads_sheet_once_and_skips_unchanged_threads(
    config_and_calls, monkeypatch
):
    config, _ = config_and_calls
    sync.save_state(config.state_file, {"spreadsheet_id": "sheet"})
    rows = [list(sync.SHEET_HEADERS)]
    spend = mail(
        "m1",
        ICICI,
        "Transaction alert",
        "Your ICICI Bank Credit Card XX7008 has been used for a transaction of "
        "INR 99.00 on Nov 02, 2026 at 10:00:00. Info: LUCKY STORE.",
    )
    runner, calls = fake_backend(
        rows, [{"id": "t1", "historyId": "7"}], {"t1": [spend]}
    )
    monkeypatch.setattr(sync, "run_google_cli", runner)
    labels = {sync.LABEL_CREDIT: "c", sync.LABEL_DEBIT: "d"}
    monkeypatch.setattr(sync, "get_label_map", lambda cfg: labels)
    exported = []
    import export_dashboard_data

    monkeypatch.setattr(
        export_dashboard_data, "export_rows", lambda r: exported.append(r) or 0
    )
    monkeypatch.setattr(sys, "argv", ["sync", "--cli", "gws", "--full"])
    assert sync.main() == 0

    def count(prefix):
        return sum(1 for a in calls if a[:2] == prefix[:2] and a[3].startswith(prefix[2]))

    assert count(["sheets", "get", "Transactions!"]) == 1
    assert count(["sheets", "get", "Tagging!"]) == 1
    assert count(["sheets", "append", "Transactions!"]) == 1
    assert exported and exported[0][-1][7] == "m1"
    state = sync.load_state(config.state_file)
    assert state["thread_history_ids"] == {"t1": "7"}
    spend["labelIds"] = ["d"]

    calls.clear()
    rows.append(["2026-11-02", "99", "credit_card", "LUCKY STORE", "", "", "", "m1"])
    monkeypatch.setattr(sys, "argv", ["sync", "--cli", "gws"])
    assert sync.main() == 0
    assert not any(a[:3] == ["gmail", "thread", "get"] for a in calls)
    assert count(["sheets", "get", "Transactions!"]) == 1


def test_missing_label_keeps_thread_pending(config_and_calls, monkeypatch):
    config, _ = config_and_calls
    sync.save_state(config.state_file, {"spreadsheet_id": "sheet"})
    spend = mail("m1", ICICI, "Transaction alert", "Card has been used, debited")
    runner, _ = fake_backend(
        [list(sync.SHEET_HEADERS)], [{"id": "t1", "historyId": "7"}], {"t1": [spend]}
    )
    monkeypatch.setattr(sync, "run_google_cli", runner)
    monkeypatch.setattr(sync, "get_label_map", lambda cfg: {"Other": "o"})
    monkeypatch.setattr(sys, "argv", ["sync", "--cli", "gws"])
    assert sync.main() == 0
    assert sync.load_state(config.state_file)["thread_history_ids"] == {}


def test_reprocess_ignores_state_cache(config_and_calls, monkeypatch):
    config, _ = config_and_calls
    sync.save_state(
        config.state_file,
        {
            "spreadsheet_id": "sheet",
            "processed_message_ids": ["m1"],
            "thread_history_ids": {"t1": "7"},
        },
    )
    spend = mail(
        "m1",
        ICICI,
        "Transaction alert",
        "Your ICICI Bank Credit Card XX7008 has been used for a transaction of "
        "INR 99.00 on Nov 02, 2026 at 10:00:00. Info: LUCKY STORE.",
    )
    runner, calls = fake_backend(
        [list(sync.SHEET_HEADERS)], [{"id": "t1", "historyId": "7"}], {"t1": [spend]}
    )
    monkeypatch.setattr(sync, "run_google_cli", runner)
    monkeypatch.setattr(sync, "get_label_map", lambda cfg: {})
    monkeypatch.setattr(
        sys, "argv", ["sync", "--cli", "gws", "--since", "2026-07-01", "--reprocess"]
    )
    assert sync.main() == 0
    appends = [a for a in calls if a[:2] == ["sheets", "append"] and a[3].startswith("Transactions!")]
    assert len(appends) == 1 and "m1" in appends[0][5]

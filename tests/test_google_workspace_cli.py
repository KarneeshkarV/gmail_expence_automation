"""Verify both CLIs use the same sync history and Google operation formats."""

import argparse
import json
import subprocess
import sys
from collections import Counter
from dataclasses import replace
from unittest.mock import Mock

import pytest

import google_workspace_cli as workspace
import sync_hdfc_expenses as sync


@pytest.fixture
def config(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    for key in ("GOOGLE_CLI", "STATE_FILE", "SPREADSHEET_ID", "GOG_ACCOUNT"):
        monkeypatch.delenv(key, raising=False)
    return sync.build_config(argparse.Namespace(dry_run=False, cli=None))


def test_default_and_cli_override(config, monkeypatch):
    assert config.google_cli == "gog"
    monkeypatch.setenv("GOOGLE_CLI", "gws")
    env_config = sync.build_config(argparse.Namespace(dry_run=True, cli=None))
    override = sync.build_config(argparse.Namespace(dry_run=True, cli="gog"))
    assert env_config.google_cli == "gws"
    assert override.google_cli == "gog"
    assert env_config.state_file == override.state_file == config.state_file
    monkeypatch.setenv("GOOGLE_CLI", "invalid")
    with pytest.raises(RuntimeError, match="Invalid GOOGLE_CLI"):
        sync.build_config(argparse.Namespace(dry_run=False, cli=None))


def test_gws_search_pagination(monkeypatch):
    request = Mock(
        side_effect=[
            {"threads": [{"id": "one"}], "nextPageToken": "next"},
            {"threads": [{"id": "two"}]},
        ]
    )
    monkeypatch.setattr(workspace, "run_gws_request", request)
    assert workspace.run_gws_operation(
        ["gmail", "search", "from:bank", "--max", "1000"]
    ) == {"threads": [{"id": "one"}, {"id": "two"}]}
    assert request.call_args.args[1]["pageToken"] == "next"


def test_gws_thread_response(monkeypatch):
    monkeypatch.setattr(
        workspace, "run_gws_request", Mock(return_value={"messages": []})
    )
    assert workspace.run_gws_operation(["gmail", "thread", "get", "thread-id"]) == {
        "thread": {"messages": []}
    }


@pytest.mark.parametrize("operation", ["get", "update", "append"])
def test_gws_sheet_values(operation, monkeypatch):
    request = Mock(return_value={"values": [["data"]]})
    monkeypatch.setattr(workspace, "run_gws_request", request)
    args = ["sheets", operation, "sheet-id", "Transactions!A:K"]
    if operation != "get":
        args.extend(["--values-json", '[["data"]]', "--input", "USER_ENTERED"])
    assert workspace.run_gws_operation(args) == {"values": [["data"]]}
    resource, params, body = request.call_args.args
    assert resource == ["sheets", "spreadsheets", "values", operation]
    assert params["spreadsheetId"] == "sheet-id"
    if operation != "get":
        assert params["valueInputOption"] == "USER_ENTERED"
        assert body["values"] == [["data"]]
    if operation == "append":
        assert params["insertDataOption"] == "INSERT_ROWS"


def test_gws_create_and_metadata(monkeypatch):
    request = Mock(return_value={"spreadsheetId": "sheet-id"})
    monkeypatch.setattr(workspace, "run_gws_request", request)
    workspace.run_gws_operation(
        ["sheets", "create", "Expenses", "--sheets", "Transactions"]
    )
    assert request.call_args.args[2] == {
        "properties": {"title": "Expenses"},
        "sheets": [{"properties": {"title": "Transactions"}}],
    }
    workspace.run_gws_operation(["sheets", "metadata", "sheet-id"])
    assert request.call_args.args == (
        ["sheets", "spreadsheets", "get"],
        {"spreadsheetId": "sheet-id"},
    )


@pytest.mark.parametrize(
    "cli,expected_label", [("gog", sync.LABEL_DEBIT), ("gws", "Label_1")]
)
def test_label_uses_backend_identifier(config, cli, expected_label, monkeypatch):
    runner = Mock(return_value={})
    monkeypatch.setattr(sync, "run_google_cli", runner)
    monkeypatch.setattr(sync, "find_bank", lambda header: True)
    message = {"id": "mail", "payload": {"headers": []}, "snippet": "debited"}
    sync.apply_bank_label(
        replace(config, google_cli=cli),
        message,
        {sync.LABEL_DEBIT: "Label_1"},
        Counter(),
    )
    assert runner.call_args.args[0][-1] == expected_label
    assert runner.call_args.args[2] == cli


def test_gws_labels_and_modify(monkeypatch):
    request = Mock(return_value={"labels": []})
    monkeypatch.setattr(workspace, "run_gws_request", request)
    workspace.run_gws_operation(["gmail", "labels", "list"])
    assert request.call_args.args == (
        ["gmail", "users", "labels", "list"],
        {"userId": "me"},
    )
    workspace.run_gws_operation(
        ["gmail", "messages", "modify", "mail", "--add", "Label_1"]
    )
    assert request.call_args.args[2] == {"addLabelIds": ["Label_1"]}


@pytest.mark.parametrize(
    "stdout,code,error",
    [
        ("not-json", 0, "Invalid JSON from gws"),
        ("[]", 0, "Invalid gws response"),
        ("", 1, "gws command failed"),
    ],
)
def test_gws_errors(stdout, code, error, monkeypatch):
    monkeypatch.setattr(
        subprocess,
        "run",
        Mock(return_value=subprocess.CompletedProcess([], code, stdout, "failure")),
    )
    with pytest.raises(RuntimeError, match=error):
        workspace.run_gws_request(
            ["gmail", "users", "labels", "list"], {"userId": "me"}
        )


def test_gws_subprocess_json(monkeypatch):
    runner = Mock(return_value=subprocess.CompletedProcess([], 0, "{}", ""))
    monkeypatch.setattr(subprocess, "run", runner)
    workspace.run_gws_request(
        ["sheets", "spreadsheets", "create"], {}, {"properties": {"title": "x"}}
    )
    command = runner.call_args.args[0]
    assert command[0] == "gws"
    assert json.loads(command[command.index("--json") + 1]) == {
        "properties": {"title": "x"}
    }


def test_auth_notification_and_no_fallback(monkeypatch):
    gog = Mock()
    notify = Mock()
    monkeypatch.setattr(sync, "run_gog", gog)
    monkeypatch.setattr(sync, "notify_gog_auth_issue", notify)
    monkeypatch.setattr(
        sync, "run_gws_operation", Mock(side_effect=RuntimeError("invalid_grant"))
    )
    with pytest.raises(RuntimeError, match="invalid_grant"):
        sync.run_google_cli(["gmail", "labels", "list"], "account", "gws")
    notify.assert_called_once_with(None, "invalid_grant", cli="gws")
    gog.assert_not_called()


def test_sheet_history_failure_aborts(config, monkeypatch):
    monkeypatch.setattr(
        sync, "run_google_cli", Mock(side_effect=RuntimeError("read failed"))
    )
    with pytest.raises(RuntimeError, match="read failed"):
        sync.read_sheet_values(config, "sheet-id", "Transactions")


def test_shared_history_across_backend_switch(config, monkeypatch):
    sync.save_state(
        config.state_file,
        {
            "spreadsheet_id": "shared-sheet",
            "processed_message_ids": ["cached-mail"],
            "last_run_date": "2026-01-01",
            "notified_unparsed_ids": ["unparsed-mail"],
        },
    )
    calls = []
    rows = [["txn_date"], ["2026-01-01", "10", "upi", "shop", "", "", "", "sheet-mail"]]

    def runner(args, account, cli):
        calls.append((cli, args))
        if args[:2] == ["sheets", "metadata"]:
            return {"sheets": [{"properties": {"title": "Transactions"}}]}
        if args[:2] == ["sheets", "get"]:
            return {"values": rows if args[3].startswith("Transactions!") else []}
        if args[:2] == ["gmail", "search"]:
            return {"threads": [{"id": "thread"}]}
        if args[:3] == ["gmail", "thread", "get"]:
            return {
                "thread": {"messages": [{"id": "cached-mail"}, {"id": "sheet-mail"}]}
            }
        return {}

    monkeypatch.setattr(sync, "run_google_cli", runner)
    parser = Mock()
    monkeypatch.setattr(sync, "parse_transaction", parser)
    for cli in ("gog", "gws"):
        monkeypatch.setattr(sys, "argv", ["sync", "--cli", cli])
        assert sync.main() == 0
    parser.assert_not_called()
    assert {cli for cli, _ in calls} == {"gog", "gws"}
    assert not any(
        args[:2] == ["sheets", "append"] and args[3].startswith("Transactions!")
        for _, args in calls
    )
    state = sync.load_state(config.state_file)
    assert state["processed_message_ids"] == ["cached-mail", "sheet-mail"]
    assert state["spreadsheet_id"] == "shared-sheet"
    assert state["notified_unparsed_ids"] == ["unparsed-mail"]


def test_retry_history_outside_search_window(config, monkeypatch):
    sync.save_state(
        config.state_file,
        {
            "spreadsheet_id": "shared-sheet",
            "retry_message_ids": ["old-mail"],
        },
    )
    calls = []

    def runner(args, account, cli):
        calls.append(args)
        if args[:2] == ["gmail", "get"]:
            return {"id": "old-mail", "threadId": "old-thread"}
        if args[:3] == ["gmail", "thread", "get"]:
            return {"thread": {"messages": [{"id": "old-mail"}]}}
        return {}

    monkeypatch.setattr(sync, "run_google_cli", runner)
    monkeypatch.setattr(
        sync,
        "parse_transaction",
        lambda message: {
            "message_id": message["id"],
            "amount": 43,
            "txn_date": "2026-07-07",
        },
    )
    monkeypatch.setattr(sys, "argv", ["sync", "--cli", "gws"])
    assert sync.main() == 0
    state = sync.load_state(config.state_file)
    assert state["retry_message_ids"] == []
    assert "old-mail" in state["processed_message_ids"]
    assert any(args[:3] == ["gmail", "thread", "get"] for args in calls)


def test_dry_run_no_writes(config, monkeypatch):
    sync.save_state(config.state_file, {"spreadsheet_id": "shared-sheet"})
    before = config.state_file.read_bytes()
    calls = []

    def runner(args, account, cli):
        calls.append(args)
        if args[:2] == ["sheets", "metadata"]:
            return {"sheets": [{"properties": {"title": "Transactions"}}]}
        return {}

    monkeypatch.setattr(sync, "run_google_cli", runner)
    monkeypatch.setattr(sys, "argv", ["sync", "--cli", "gws", "--dry-run"])
    assert sync.main() == 0
    assert config.state_file.read_bytes() == before
    assert not config.health_file.exists()
    assert not any(
        args[1] in ("append", "update", "create", "messages") for args in calls
    )

"""Verify gws failures cannot silently truncate history or switch tools."""

from unittest.mock import Mock

import pytest

import google_workspace_cli as workspace


def test_repeated_page_token_aborts(monkeypatch):
    monkeypatch.setattr(
        workspace,
        "run_gws_request",
        Mock(return_value={"threads": [{"id": "one"}], "nextPageToken": "same"}),
    )
    with pytest.raises(RuntimeError, match="repeated page token"):
        workspace.run_gws_operation(["gmail", "search", "query", "--max", "1000"])


def test_missing_gws_executable_has_clear_error(monkeypatch):
    monkeypatch.setattr(
        workspace.subprocess, "run", Mock(side_effect=FileNotFoundError("gws"))
    )
    with pytest.raises(RuntimeError, match="gws executable failed"):
        workspace.run_gws_request(["gmail", "users", "labels", "list"], {})

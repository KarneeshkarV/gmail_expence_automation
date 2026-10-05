"""Run Google Workspace operations with gws using the sync response format."""

from __future__ import annotations

import json
import subprocess
from typing import Any, Dict, List, Optional


def validate_google_cli(cli: str) -> str:
    """Reject invalid CLI choices before any Google operation."""
    if cli not in ("gog", "gws"):
        raise RuntimeError("Invalid GOOGLE_CLI: expected gog or gws")
    return cli


def run_gws_request(
    resource: List[str], params: Dict[str, Any], body: Optional[Dict[str, Any]] = None
) -> Dict[str, Any]:
    cmd = ["gws"] + resource + ["--params", json.dumps(params), "--format", "json"]
    if body is not None:
        cmd.extend(["--json", json.dumps(body)])
    try:
        proc = subprocess.run(cmd, capture_output=True, text=True)
    except OSError as exc:
        raise RuntimeError(f"gws executable failed: {exc}") from exc
    if proc.returncode != 0:
        raise RuntimeError(
            f"gws command failed: {' '.join(resource)}\n"
            f"stdout: {proc.stdout}\nstderr: {proc.stderr}"
        )
    try:
        payload = json.loads(proc.stdout) if proc.stdout.strip() else {}
    except json.JSONDecodeError as exc:
        raise RuntimeError(f"Invalid JSON from gws: {exc}") from exc
    if not isinstance(payload, dict):
        raise RuntimeError("Invalid gws response: expected a JSON object")
    return payload


def run_gws_operation(args: List[str]) -> Dict[str, Any]:
    """Use native gws APIs but return the existing sync operation response shape."""
    if args[:2] == ["gmail", "search"]:
        limit = int(args[args.index("--max") + 1])
        threads: List[Dict[str, Any]] = []
        params: Dict[str, Any] = {"userId": "me", "q": args[2]}
        seen_tokens = set()
        while len(threads) < limit:
            params["maxResults"] = min(500, limit - len(threads))
            page = run_gws_request(["gmail", "users", "threads", "list"], params)
            threads.extend(page.get("threads", []))
            token = page.get("nextPageToken")
            if not token:
                break
            if token in seen_tokens:
                raise RuntimeError("gws pagination failed: repeated page token")
            seen_tokens.add(token)
            params["pageToken"] = token
        return {"threads": threads[:limit]}
    if args[:2] == ["gmail", "get"]:
        return run_gws_request(
            ["gmail", "users", "messages", "get"],
            {"userId": "me", "id": args[2], "format": "full"},
        )
    if args[:3] == ["gmail", "thread", "get"]:
        return {
            "thread": run_gws_request(
                ["gmail", "users", "threads", "get"],
                {"userId": "me", "id": args[3], "format": "full"},
            )
        }
    if args[:3] == ["gmail", "labels", "list"]:
        return run_gws_request(["gmail", "users", "labels", "list"], {"userId": "me"})
    if args[:3] == ["gmail", "messages", "modify"]:
        return run_gws_request(
            ["gmail", "users", "messages", "modify"],
            {"userId": "me", "id": args[3]},
            {"addLabelIds": [args[args.index("--add") + 1]]},
        )
    if args[:2] == ["sheets", "create"]:
        return run_gws_request(
            ["sheets", "spreadsheets", "create"],
            {},
            {
                "properties": {"title": args[2]},
                "sheets": [{"properties": {"title": args[args.index("--sheets") + 1]}}],
            },
        )
    if args[:2] == ["sheets", "metadata"]:
        return run_gws_request(
            ["sheets", "spreadsheets", "get"], {"spreadsheetId": args[2]}
        )
    if args[0] == "sheets" and args[1] in ("get", "update", "append"):
        operation = args[1]
        params = {"spreadsheetId": args[2], "range": args[3]}
        body = None
        if operation != "get":
            params["valueInputOption"] = args[args.index("--input") + 1]
            body = {
                "range": args[3],
                "majorDimension": "ROWS",
                "values": json.loads(args[args.index("--values-json") + 1]),
            }
            if operation == "append":
                params["insertDataOption"] = "INSERT_ROWS"
        return run_gws_request(
            ["sheets", "spreadsheets", "values", operation], params, body
        )
    raise RuntimeError(f"Unsupported gws operation: {args[:3]}")

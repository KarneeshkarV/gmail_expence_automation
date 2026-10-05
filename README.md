# HDFC Expense Sync (gog or gws + Google Sheets)

Sync HDFC credit card and UPI debit expenses from Gmail into a Google Sheet.

## What is included

- `sync_hdfc_expenses.py`: pulls emails using `gog` or `gws`, parses expenses, writes rows to Google Sheets.
- `run_hdfc_sync.sh`: cron-friendly wrapper that runs sync only when CPU and RAM are below thresholds.
- `.env.example`: environment configuration template.

Debit card parsing is intentionally disabled for now.

## 1) Prerequisites

- Either `gog` or `gws` installed and authenticated for Gmail + Sheets.
- Python 3.9+.

Useful checks:

```bash
gog auth status
gog gmail --help
gog sheets --help
```

### Optional gws setup

`gws` is an alternative to `gog`, not a replacement for the existing setup.
It is not an officially supported Google product, and its commands can change before v1.0.
This integration was checked against `gws 0.22.5`.

Install the binary from [Google Workspace CLI releases](https://github.com/googleworkspace/cli/releases) and put it on your `PATH`.
Alternatively, use pnpm with the required 14-day package release-age limit:

```bash
pnpm add -g @googleworkspace/cli --minimum-release-age=20160
```

Authenticate separately from `gog`:

```bash
gws auth setup
gws auth login -s gmail,sheets
gws auth status
```

`gws auth setup` requires `gcloud`.
Without `gcloud`, follow the [manual OAuth setup](https://github.com/googleworkspace/cli#manual-oauth-setup-google-cloud-console).
Grant Gmail label modification and Sheets access when you select scopes.
`GOG_ACCOUNT` applies only to `gog`; `gws` uses its own configured credentials.
For unattended runs, use the credential options documented by `gws`, such as `GOOGLE_WORKSPACE_CLI_CREDENTIALS_FILE`.
Do not commit credentials or tokens.

## 2) Configure

```bash
cp .env.example .env
```

Edit `.env`:

- `GOOGLE_CLI`: `gog` or `gws`, default `gog`.
- `GOG_ACCOUNT`: your Google account email used by `gog` only.
- `SPREADSHEET_ID`: optional. Leave empty to auto-create on first run.
- `LOOKBACK_DAYS`: first scan window (default 90).
- `CPU_THRESHOLD` / `RAM_THRESHOLD`: wrapper run limits (default 50).

## 3) First run

```bash
chmod +x run_hdfc_sync.sh
./run_hdfc_sync.sh
```

Dry run (parse only, no writes):

```bash
python3 sync_hdfc_expenses.py --dry-run
```

Select a tool for one sync or dashboard export:

```bash
uv run sync_hdfc_expenses.py --cli gws --dry-run
uv run export_dashboard_data.py --cli gws
```

`--cli` overrides `GOOGLE_CLI` for that command.
Set `GOOGLE_CLI=gws` in `.env` to use it for all wrapper steps.
A failure does not cause an automatic switch to the other tool.

### Shared cache and history

Both tools use the same `STATE_FILE`, default `.hdfc_sync_state.json`.
They share the spreadsheet ID, processed Gmail message IDs, last successful run date, and unparsed-message notification history.
The health and unparsed-message files are also shared.
No state migration or reset is needed when you switch tools.
Both tools must use the same Google account and spreadsheet.
Do not reuse the same state file for different accounts.

The spreadsheet also provides deduplication history if the local state file is missing.
A failed transaction-sheet read stops the sync rather than treating history as empty.
Gmail and Sheets responses are not cached, so tag edits and new messages remain visible.
Use `run_hdfc_sync.sh` for scheduled runs; its shared lock prevents concurrent wrapper runs with either tool.
Do not run direct sync commands concurrently with the wrapper.

## 4) Daily cron

Open crontab:

```bash
crontab -e
```

Run once per day at 9:00 AM:

```cron
0 9 * * * /home/karneeshkar/Desktop/personal/gmail_expence_automation/run_hdfc_sync.sh
```

## Verification

Run the tests without installing project dependencies:

```bash
uv run --with pytest pytest -q
ruff check .
bash -n run_hdfc_sync.sh
```

Tests use mocked Google CLI responses and do not access Gmail or Sheets.

## Sheet columns

- `txn_date`
- `amount`
- `mode` (`credit_card` or `upi`)
- `merchant_or_payee`
- `account_or_card`
- `reference_no`
- `subject`
- `message_id`
- `snippet`
- `synced_at`
- `tag`
- `original_amount`
- `currency`

Column B, `amount`, contains INR amounts only.
Foreign-currency expenses leave column B empty and store their original amount and currency in columns L and M.
Existing rows with no currency remain INR.
The dashboard exports foreign-currency expenses separately and excludes them from INR totals.

## Notes

- Only expense-like entries are inserted (`debited`, `spent`, etc.).
- Credit/refund/reversal emails are skipped.
- De-duplication is done via Gmail `message_id` in local state file (`.hdfc_sync_state.json`).
- If a snippet cannot be parsed, the parser reads the full Gmail MIME body.
- Failed expense message IDs stay in a shared retry queue, even after they leave the normal search window.
- Retry failures stop the run rather than discard the message.
- Older debug records marked `expense_unparsed` seed the retry queue automatically.

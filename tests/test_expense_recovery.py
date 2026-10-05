"""Regression tests for truncated alerts and foreign currency expenses."""

import base64

from gmail_message_body import gmail_body_text
from sync_hdfc_expenses import parse_icici_credit_card, parse_transaction


def test_truncated_upi_uses_html_body():
    body = (
        "Rs.43.00 is debited from your account ending 8727 towards VPA "
        "shop@bank (ROPPEN TRANSPORTATION SERVICES PRIVATE LIMITED) on 07-07-26. "
        "UPI reference number is 125879772903"
    )
    message = {
        "id": "mail",
        "snippet": body[:100],
        "payload": {
            "headers": [
                {"name": "From", "value": "alerts@hdfcbank.net"},
                {"name": "Subject", "value": "You have done a UPI txn"},
            ],
            "mimeType": "text/html",
            "body": {"data": base64.urlsafe_b64encode(body.encode()).decode()},
        },
    }
    txn = parse_transaction(message)
    assert txn["amount"] == 43
    assert txn["txn_date"] == "2026-07-07"
    assert txn["currency"] == "INR"


def test_foreign_currency_does_not_enter_inr_amount():
    txn = parse_icici_credit_card(
        "Transaction alert for your ICICI Bank Credit Card",
        "Your ICICI Bank Credit Card XX7008 has been used for a transaction of "
        "USD 7.00 on Sep 07, 2026 at 01:08:28. Info: RENDER.COM. "
        "The Available Credit Limit on your card is INR 1,94823.61",
    )
    assert txn["amount"] == ""
    assert txn["original_amount"] == 7
    assert txn["currency"] == "USD"
    assert txn["txn_date"] == "2026-09-07 01:08:28"


def test_inr_card_still_parses():
    txn = parse_icici_credit_card(
        "Credit Card",
        "Credit Card XX7008 has been used for a transaction of "
        "INR 331.00 on Jul 13, 2026 at 06:03:44. Info: Cafe.",
    )
    assert txn["amount"] == 331
    assert txn["currency"] == "INR"


def test_plain_body_preferred_over_html():
    def part(mime, text):
        return {
            "mimeType": mime,
            "body": {"data": base64.urlsafe_b64encode(text.encode()).decode()},
        }

    assert (
        gmail_body_text(
            {
                "payload": {
                    "parts": [
                        part("text/html", "<b>html</b>"),
                        part("text/plain", "plain"),
                    ]
                }
            }
        )
        == "plain"
    )

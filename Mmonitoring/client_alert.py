"""
Email to the client's helpdesk (their ticketing inbox) when an invoice could
not be posted to Business Central and has stopped retrying (ERP_POST 'E'),
plus a copy to each internal address below.

Sent through the ContinuFlow notification API, which takes one recipient per
call, using the same ContinuFlow login as the invoice PDF download
(CF_API_LOGIN_URL / CF_API_USERNAME / CF_API_PASSWORD in uat_config).

App settings:
    CF_NOTIFY_URL     the notification endpoint, e.g.
                      https://notification.cf.com/api/v1/email
    CLIENT_ALERT_TO   the client's helpdesk address
Not set = no emails (only logged).

Sending an alert never fails the posting: any problem is only logged
("Client alert not sent ...").
"""

import html
import logging
import os

import requests

import uat_config as cfg

log = logging.getLogger("client_alert")

# Internal copies of every client alert - add the addresses here
INTERNAL_ALERT_TO = [
    # "monitoring-dl@continuserve.com",
]

# What the client should check, by the kind of failure
FIX_HINT = {
    "held": "Please check the invoice data in ContinuFlow (vendor, GL code, "
            "GRN / receipt, division) and the related master data in "
            "Business Central.",
    "bc_error": "Business Central rejected the invoice. Please correct the "
                "issue in Business Central (for example the posting period, "
                "vendor or dimension setup) or in the invoice data in "
                "ContinuFlow.",
    "error": "This is a technical error. The ContinuServe support team has "
             "been notified and will follow up.",
}


def _cf_token() -> str:
    """ContinuFlow API token - same login as the invoice PDF download."""
    login = requests.post(cfg.CF_API_LOGIN_URL, timeout=60, json={
        "loginBody": {"Source": "m2m",
                      "UserName": cfg.CF_API_USERNAME,
                      "Password": cfg.CF_API_PASSWORD}})
    login.raise_for_status()
    return login.json()["token"]


def send_invoice_failure(info: dict, status: str, reason: str) -> str:
    """
    Email one failed invoice to the client helpdesk and the internal list.
    info: RECORD_ID, DOC_NO, INVOICE_TYPE, VEND_CODE, VENDOR_NAME,
    INVOICE_NUMBER, INVOICE_DATE. status: 'held', 'bc_error' or 'error'.
    Returns a one-line result for bc.InvoicePostLog.
    """
    url = os.environ.get("CF_NOTIFY_URL")
    recipients = [a for a in [os.environ.get("CLIENT_ALERT_TO"),
                              *INTERNAL_ALERT_TO] if a]
    if not url or not recipients:
        log.warning("CF_NOTIFY_URL or CLIENT_ALERT_TO not set - no client "
                    "alert for record %s", info.get("RECORD_ID"))
        return "skipped: CF_NOTIFY_URL or CLIENT_ALERT_TO not set"

    e = lambda v: html.escape("" if v is None else str(v))     # noqa: E731
    doc_no, record_id = info.get("DOC_NO"), info.get("RECORD_ID")
    subject = (f"Continuserve | Duraserv - Invoice not posted to Business "
               f"Central - {doc_no} (Record {record_id})")
    invoice_date = str(info.get("INVOICE_DATE") or "")[:10]
    body_html = (
        f"<p>Invoice <b>{e(doc_no)}</b> could not be posted to Business "
        f"Central after {cfg.MAX_ATTEMPTS} attempts.</p>"
        "<table cellpadding='4' style='border-collapse:collapse'>"
        f"<tr><td><b>Vendor</b></td><td>{e(info.get('VEND_CODE'))} - "
        f"{e(info.get('VENDOR_NAME'))}</td></tr>"
        f"<tr><td><b>Vendor invoice no.</b></td>"
        f"<td>{e(info.get('INVOICE_NUMBER'))}</td></tr>"
        f"<tr><td><b>Invoice date</b></td><td>{e(invoice_date)}</td></tr>"
        f"<tr><td><b>Invoice type</b></td>"
        f"<td>{e(info.get('INVOICE_TYPE'))}</td></tr>"
        f"<tr><td><b>Reason</b></td><td>{e(reason)}</td></tr>"
        "</table>"
        f"<p><b>To fix:</b> {e(FIX_HINT.get(status, FIX_HINT['error']))}</p>"
        "<p><b>Then:</b> repost the invoice from ContinuFlow.</p>"
        f"<p>Reference: ContinuFlow record {e(record_id)}.</p>")

    try:
        token = _cf_token()
    except Exception as ex:
        log.exception("Client alert not sent (ContinuFlow login failed) - "
                      "record %s", record_id)
        return f"failed: ContinuFlow login - {ex}"[:500]

    sent, failed = [], []
    for address in recipients:              # the API takes one 'to' per call
        try:
            r = requests.post(url, timeout=30,
                              headers={"Authorization": f"Bearer {token}"},
                              json={"to": address, "subject": subject,
                                    "body_html": body_html,
                                    "attachments": []})
            if r.status_code >= 400:
                failed.append(f"{address} (HTTP {r.status_code} {r.text[:200]})")
            else:
                sent.append(address)
        except Exception as ex:
            failed.append(f"{address} ({ex})")

    if failed:
        log.error("Client alert not sent to %s - record %s", failed, record_id)
    else:
        log.info("Client alert sent to %s - record %s", sent, record_id)
    return (f"sent to {', '.join(sent) or 'nobody'}"
            + (f"; NOT sent to {'; '.join(failed)}" if failed else ""))[:4000]

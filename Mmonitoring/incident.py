"""
Tickets in the company's Incident Management Platform for the integration's
failures:
    dead_letter  BC events that couldn't be loaded (bc.FailedEvents) - one
                 ticket per event batch
    invoice      an invoice whose posting retries are used up (ERP_POST 'E')
    renewal      BC webhook subscriptions that failed to renew - one ticket
                 per renewal run

App settings:
    INCIDENT_URL         the POST endpoint. Not set = no tickets (only logged)
    INCIDENT_DEFAULTS    JSON with the fixed body fields, copied from the
                         working Postman request (CLIENT ID, DEPARTMENT_ID,
                         EMPLOYEE_ID, WORKFLOW_ID, WORK TYPE, ISSUE_TYPE,
                         TAGS, HAS_ATTACHMENTS, FROM / TO / CREATED_BY ...)
    INCIDENT_HEADERS     optional JSON of extra request headers, e.g. an API
                         key (keep any key in Key Vault)
    INCIDENT_PRIORITIES  optional JSON, default
                         {"invoice": "P2", "renewal": "P3", "dead_letter": "P3"}
    INCIDENT_PREFIX      optional ticket summary prefix,
                         default "[Duraserv BC-CF]"

Raising a ticket never fails the integration: any problem is only logged.
"""

import json
import logging
import os
import uuid

import requests

log = logging.getLogger("incident")

PRIORITIES = {"invoice": "P2", "renewal": "P3", "dead_letter": "P3"}


def _json_setting(name: str) -> dict:
    try:
        return json.loads(os.environ.get(name) or "{}")
    except ValueError:
        log.error("App setting %s is not valid JSON - ignored", name)
        return {}


def raise_incident(kind: str, summary: str, description: str) -> None:
    """POST one ticket. kind: 'dead_letter', 'invoice' or 'renewal'."""
    prefix = os.environ.get("INCIDENT_PREFIX", "[Duraserv BC-CF]")
    summary = f"{prefix} {summary}"
    url = os.environ.get("INCIDENT_URL")
    if not url:
        log.warning("INCIDENT_URL not set - no ticket raised for: %s", summary)
        return

    body = {
        **_json_setting("INCIDENT_DEFAULTS"),
        "ISSUE_DETAILS_UUID": str(uuid.uuid4()),
        "ISSUE_SUMMARY": summary[:250],
        "ISSUE_DESCRIPTION": description[:4000],
        "PRIORITY": {**PRIORITIES,
                     **_json_setting("INCIDENT_PRIORITIES")}.get(kind, "P3"),
        # Target date - decided later. To use it, add at the top:
        #   from datetime import datetime, timedelta, timezone
        # "TARGET DATE": (datetime.now(timezone.utc) + timedelta(days=1))
        #                .strftime("%Y-%m-%dT%H:%M:%S.000Z"),
    }
    try:
        r = requests.post(url, json=body, timeout=15,
                          headers=_json_setting("INCIDENT_HEADERS"))
        if r.status_code >= 400:
            log.error("Ticket not created (%s): HTTP %s %s - %s",
                      kind, r.status_code, r.text[:500], summary)
        else:
            log.info("Ticket created (%s, %s): %s",
                     kind, body["ISSUE_DETAILS_UUID"], summary)
    except Exception:
        log.exception("Ticket not created (%s): %s", kind, summary)
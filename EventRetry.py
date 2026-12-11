import json
import logging
import os
import re
import time
from datetime import date, datetime, timedelta, timezone
from typing import List
import requests
import azure.functions as func
import pymssql
from azure.eventhub import EventData
from azure.eventhub.aio import EventHubProducerClient

import cf_direct
import health_check
import incident
import invoice_poster
import uat_config as uat
from bc_http import bc_get, bc_get_all, bc_request

app = func.FunctionApp()

# ---------------------------------------------------------------------------
# Shared config / helpers
# ---------------------------------------------------------------------------

EXPECTED_CLIENT_STATE = os.environ["BC_CLIENT_STATE"]
EVENTHUB_CONN_STR = os.environ["EventHubConnection"]
EVENTHUB_NAME = "bc-ds-events"

SQL_SERVER = os.environ["SQL_SERVER"]      # "<server>.database.windows.net"
SQL_DATABASE = os.environ["SQL_DATABASE"]
SQL_USER = os.environ["SQL_USER"]
SQL_PASSWORD = os.environ["SQL_PASSWORD"]

BC_API_BASE = (
    "https://api.businesscentral.dynamics.com/v2.0/"
    f"{os.environ.get('BC_ENVIRONMENT', 'Sandbox-June-2026')}"
)
BC_HTTP_TIMEOUT = 30

COMPANY_CONFIG: dict[str, str] = json.loads(os.environ.get("BC_COMPANY_ID", "{}"))

# ---------------------------------------------------------------------------
# Entities that land in bc.stg_* tables. Everything in
# cf_direct.DIRECT_ENTITIES (vendors, POs, receipts) is handled by cf_direct
# instead.
#
# Key = the entity name as it appears in the webhook "resource" path.
# Columns = the BC field names. Every row also gets company_name (from
# BC_COMPANY_ID) and company_id (the BC company id), as in the table DDL.
# ---------------------------------------------------------------------------

ENTITY_CONFIG = {
    "accounts": {
        "table": "bc.stg_accounts",
        "columns": ["accountType", "blocked", "category",
                    "consolidationCreditAccount", "consolidationDebitAccount",
                    "consolidationTranslationMethod", "directPosting",
                    "displayName", "excludeFromConsolidation", "id",
                    "lastModifiedDateTime", "netChange", "number",
                    "subCategory"],
    },
    "dimensionValues": {
        "table": "bc.stg_dimensionValues",
        "columns": ["id", "code", "dimensionId", "displayName",
                    "consolidationCode", "lastModifiedDateTime"],
    },
    "locations": {
        "table": "bc.stg_locations",
        "columns": ["addressLine1", "addressLine2", "city", "code", "contact",
                    "country", "displayName", "email", "id",
                    "lastModifiedDateTime", "phoneNumber", "postalCode",
                    "state", "website"],
    },
    "items": {
        "table": "bc.stg_items",
        "columns": ["id", "number", "displayName", "type", "itemCategoryId",
                    "itemCategoryCode", "blocked", "baseUnitOfMeasureId",
                    "baseUnitOfMeasureCode", "gtin", "inventory",
                    "unitPrice", "priceIncludesTax", "unitCost",
                    "taxGroupId", "taxGroupCode",
                    "generalProductPostingGroupId",
                    "generalProductPostingGroupCode",
                    "inventoryPostingGroupId", "inventoryPostingGroupCode",
                    "lastModifiedDateTime"],
    },
    "purchaseInvoices": {
        "table": "bc.stg_purchaseInvoices",
        "columns": ["buyFromAddressLine1", "buyFromAddressLine2", "buyFromCity",
                    "buyFromCountry", "buyFromPostCode", "buyFromState",
                    "currencyCode", "currencyId", "discountAmount",
                    "discountAppliedBeforeTax", "dueDate", "id", "invoiceDate",
                    "lastModifiedDateTime", "number", "orderId", "orderNumber",
                    "payToAddressLine1", "payToAddressLine2", "payToCity",
                    "payToContact", "payToCountry", "payToName",
                    "payToPostCode", "payToState", "payToVendorId",
                    "payToVendorNumber", "postingDate", "pricesIncludeTax",
                    "purchaser", "shipToAddressLine1", "shipToAddressLine2",
                    "shipToCity", "shipToContact", "shipToCountry",
                    "shipToName", "shipToPostCode", "shipToState",
                    "shortcutDimension1Code", "shortcutDimension2Code",
                    "status", "totalAmountExcludingTax",
                    "totalAmountIncludingTax", "totalTaxAmount", "vendorId",
                    "vendorInvoiceNumber", "vendorName", "vendorNumber"],
    },
    "purchaseInvoiceLines": {
        "table": "bc.stg_purchaseInvoiceLines",
        "columns": ["id", "documentId", "sequence", "itemId", "accountId",
                    "lineType", "lineObjectNumber", "description",
                    "description2", "unitOfMeasureId", "unitOfMeasureCode",
                    "quantity", "unitCost", "discountAmount",
                    "discountPercent", "discountAppliedBeforeTax",
                    "amountExcludingTax", "taxCode", "taxPercent",
                    "totalTaxAmount", "amountIncludingTax",
                    "invoiceDiscountAllocation", "netAmount", "netTaxAmount",
                    "netAmountIncludingTax", "expectedReceiptDate",
                    "itemVariantId", "locationId"],
    },
}

# Lines have no webhook of their own; the parent document's event re-reads
# them. parent entity -> line entity (linked on documentId).
CHILD_ENTITY = {"purchaseInvoices": "purchaseInvoiceLines"}


def extract_company_entity_and_id(resource: str) -> tuple[str, str, str] | tuple[None, None, None]:
    # resource looks like: api/v2.0/companies(...)/vendors(26814998-936a-401c-81c1-0e848a64971d)
    m = re.search(r"companies\(([0-9a-fA-F-]+)\)/([A-Za-z]+)\(([0-9a-fA-F-]+)\)\s*$", resource)
    if not m:
        return None, None, None
    return m.group(1), m.group(2), m.group(3)


def get_sql_connection():
    return pymssql.connect(
        server=SQL_SERVER,
        user=SQL_USER,
        password=SQL_PASSWORD,
        database=SQL_DATABASE,
    )


class SqlSession:
    """One SQL connection, opened on first use and reused across a batch."""

    def __init__(self):
        self._conn = None

    @property
    def conn(self):
        if self._conn is None:
            self._conn = get_sql_connection()
        return self._conn

    def reset(self):
        try:
            if self._conn is not None:
                self._conn.close()
        except Exception:
            logging.debug("Ignoring error closing a SQL connection",
                          exc_info=True)
        finally:
            self._conn = None

    close = reset


# ---------------------------------------------------------------------------
# Function 1 — BC Webhook Receiver (HTTP trigger)
#   Answers the validation handshake and forwards notifications to Event Hub.
# ---------------------------------------------------------------------------

@app.route(route="BcWebhookReceiver", auth_level=func.AuthLevel.FUNCTION, methods=["POST"])
async def BcWebhookReceiver(req: func.HttpRequest) -> func.HttpResponse:
    validation_token = req.params.get("validationToken")
    if validation_token:
        return func.HttpResponse(validation_token, status_code=200, mimetype="text/plain")

    try:
        body = req.get_json()
    except ValueError:
        return func.HttpResponse("Bad request", status_code=400)

    items = body.get("value", [])
    to_send = [i for i in items if i.get("clientState") == EXPECTED_CLIENT_STATE]

    dropped = len(items) - len(to_send)
    if dropped:
        logging.warning("Dropped %d event(s) with mismatched clientState", dropped)

    if to_send:
        producer = EventHubProducerClient.from_connection_string(
            EVENTHUB_CONN_STR, eventhub_name=EVENTHUB_NAME
        )
        async with producer:
            for item in to_send:
                _, _, record_id = extract_company_entity_and_id(item.get("resource", ""))
                # Same record -> same partition, so its events stay in order.
                batch = await producer.create_batch(partition_key=record_id)
                batch.add(EventData(json.dumps(item)))
                await producer.send_batch(batch)

    return func.HttpResponse(status_code=200)


# ---------------------------------------------------------------------------
# Function 2 — Event Processor (Event Hub trigger)
#   cf_direct entities go straight to the CF dbo tables; the rest land in
#   bc.stg_*.
# ---------------------------------------------------------------------------

def upsert_stg(conn, entity: str, record: dict, company_id: str,
               company_name: str) -> None:
    """MERGE one BC record into its bc.stg_ table (keyed on id + company_id)."""
    table = ENTITY_CONFIG[entity]["table"]
    columns = ["company_name", "company_id"] + ENTITY_CONFIG[entity]["columns"]
    params = {c: cf_direct.val(record.get(c)) for c in columns}
    params.update(company_name=company_name, company_id=company_id)

    conn.cursor().execute(
        f"""
        MERGE {table} AS target
        USING (SELECT %(id)s AS id, %(company_id)s AS company_id) AS src
        ON target.id = src.id AND target.company_id = src.company_id
        WHEN MATCHED THEN UPDATE SET
            {", ".join(f"{c} = %({c})s" for c in columns
                       if c not in ("id", "company_id"))}
        WHEN NOT MATCHED THEN
            INSERT ({", ".join(columns)})
            VALUES ({", ".join(f"%({c})s" for c in columns)});
        """,
        params,
    )
    conn.commit()


def apply_stg_event(conn, change_type, entity, record_id, resource,
                    company_id, company_name) -> None:
    table = ENTITY_CONFIG[entity]["table"]
    child = CHILD_ENTITY.get(entity)
    cursor = conn.cursor()

    if change_type == "deleted":
        # Hard delete; a deleted document's lines go with it.
        cursor.execute(f"DELETE FROM {table} WHERE id = %s AND company_id = %s",
                       (record_id, company_id))
        conn.commit()

        if entity == "purchaseInvoices":
            cf_direct.delete_invoice_status(conn, company_id, record_id)

        if child:
            cursor.execute(
                f"DELETE FROM {ENTITY_CONFIG[child]['table']} "
                f"WHERE documentId = %s AND company_id = %s",
                (record_id, company_id))
            conn.commit()
        return

    record = bc_get(f"{BC_API_BASE}/{resource.lstrip('/')}",
                    timeout=BC_HTTP_TIMEOUT)
    upsert_stg(conn, entity, record, company_id, company_name)
    if entity == "purchaseInvoices":
        cf_direct.upsert_invoice_status(conn, company_id, record)
        if record.get("status") in invoice_poster.POSTED_STATUSES:
            invoice_poster.mark_posted_in_bc(conn, record["id"])

    if child:
        lines = bc_get_all(f"{BC_API_BASE}/{resource.lstrip('/')}/{child}",
                           allow_404=True, timeout=BC_HTTP_TIMEOUT)
        replace_stg_lines(conn, entity, record_id, company_id, company_name,
                          lines)


def replace_stg_lines(conn, entity, record_id, company_id, company_name,
                      lines) -> None:
    """
    Replace a document's lines with what BC holds now, in one transaction:
    delete-then-insert also drops lines removed in BC. A failure leaves the
    old lines (the connection is rolled back or reset).
    """
    child = CHILD_ENTITY[entity]
    line_table = ENTITY_CONFIG[child]["table"]
    columns = ["company_name", "company_id"] + ENTITY_CONFIG[child]["columns"]
    cursor = conn.cursor()

    cursor.execute(
        f"DELETE FROM {line_table} WHERE documentId = %s AND company_id = %s",
        (record_id, company_id))
    removed = cursor.rowcount
    if lines:
        cursor.executemany(
            f"INSERT INTO {line_table} ({', '.join(columns)}) "
            f"VALUES ({', '.join('%s' for _ in columns)})",
            [(company_name, company_id)
             + tuple(cf_direct.val(line.get(c))
                     for c in ENTITY_CONFIG[child]["columns"])
             for line in lines])
    conn.commit()
    logging.info("Synced %s for %s %s (%s): %s row(s) replaced %s",
                 child, entity, record_id, company_name, len(lines), removed)


# Staging entities that can be backfilled (lines come with their document)
STAGING_BACKFILL = [e for e in ENTITY_CONFIG if e not in CHILD_ENTITY.values()]


def backfill_stg(conn, entity, company_ids=None, modified_since=None,
                 top=None) -> dict:
    """
    Re-read a staging entity from BC and MERGE every record, as the webhooks
    do. Documents (purchaseInvoices) come with their lines ($expand) and get
    their lines replaced. modified_since ('2026-11-01') limits it to records
    changed since then.
    """
    child = CHILD_ENTITY.get(entity)
    summary = {"entity": entity, "companies": {}}

    for cf_company in company_ids or uat.COMPANY_IDS:
        bc_guid = uat.bc_company_guid(cf_company)
        company_name = COMPANY_CONFIG.get(bc_guid)

        query = []
        if modified_since:
            query.append(f"$filter=lastModifiedDateTime gt {modified_since}T00:00:00Z")
        if top:
            query.append(f"$top={int(top)}")
        if child:
            query.append(f"$expand={child}")
        records = bc_get_all(
            f"{BC_API_BASE}/api/v2.0/companies({bc_guid})/{entity}"
            + ("?" + "&".join(query) if query else ""),
            timeout=BC_HTTP_TIMEOUT)

        counts, errors = {"read": len(records), "written": 0, "failed": 0}, []
        for rec in records:
            lines = (rec.pop(child, None) or []) if child else None
            try:
                upsert_stg(conn, entity, rec, bc_guid, company_name)
                if entity == "purchaseInvoices":
                    cf_direct.upsert_invoice_status(conn, bc_guid, rec)
                if child:
                    replace_stg_lines(conn, entity, rec["id"], bc_guid,
                                      company_name, lines)
                counts["written"] += 1
            except Exception as e:
                conn.rollback()
                counts["failed"] += 1
                if len(errors) < 20:
                    errors.append({"id": rec.get("id"), "error": str(e)[:300]})
        summary["companies"][cf_company] = {**counts, "errors": errors}

    return summary


def sync_one(conn, entity, cf_company, record_id) -> str:
    """Re-sync ONE record from BC (e.g. a failed event), any entity."""
    bc_guid = uat.bc_company_guid(cf_company)
    if entity in cf_direct.DIRECT_ENTITIES:
        return cf_direct.handle_event(conn, "updated", entity, bc_guid,
                                      record_id)
    apply_stg_event(conn, "updated", entity, record_id,
                    f"api/v2.0/companies({bc_guid})/{entity}({record_id})",
                    bc_guid, COMPANY_CONFIG.get(bc_guid))
    return "synced"


# ---------------------------------------------------------------------------
# bc.FailedEvents resolution
#   Status 'Open' when a failed event is written; 'Resolved' + ResolvedOn
#   once its record is re-synced: by Id (replays that event), by record id,
#   or by a backfill / refresh of its entity that finished without failures.
#   Open ones: SELECT * FROM bc.FailedEvents WHERE ResolvedOn IS NULL
# ---------------------------------------------------------------------------

# a backfill of a document entity also re-reads its lines
COVERS = {"purchaseOrders": ["purchaseOrders", "purchaseOrderLines"],
          "purchaseReceipts": ["purchaseReceipts", "purchaseReceiptLines"],
          "purchaseInvoices": ["purchaseInvoices", "purchaseInvoiceLines"]}


def _utcnow():
    return datetime.now(timezone.utc).replace(tzinfo=None)


def resolve_failed_events(conn, resources, before, since=None) -> int:
    """
    Mark open failed events as resolved: payload resource matching one of
    `resources` (LIKE patterns), failed before `before` (and on/after
    `since`). 'deleted' events are left open - a re-sync doesn't apply them.
    """
    resolved = 0
    cur = conn.cursor()
    for pattern in resources:
        cur.execute(
            "UPDATE bc.FailedEvents SET Status = 'Resolved', "
            "ResolvedOn = SYSUTCDATETIME() "
            "WHERE ResolvedOn IS NULL AND Payload LIKE %s "
            "AND Payload NOT LIKE %s AND FailedOn < %s"
            + (" AND FailedOn >= %s" if since else ""),
            (pattern, '%"changeType":%"deleted"%', before)
            + ((since,) if since else ()))
        resolved += cur.rowcount or 0
    conn.commit()
    return resolved


def run_backfill(conn, entity, company_ids=None, modified_since=None,
                 top=None) -> dict:
    """
    Backfill an entity (cf_direct or staging), then resolve its failed
    events for every company that finished without failures. Not after a
    $top run - that doesn't re-read everything.
    """
    started = _utcnow()
    backfill = (cf_direct.backfill
                if entity in cf_direct.BACKFILL_ENTITIES else backfill_stg)
    summary = backfill(conn, entity, company_ids=company_ids,
                       modified_since=modified_since, top=top)
    resolved = 0
    if not top:
        for cf_company, counts in summary["companies"].items():
            if counts.get("failed"):
                continue
            guid = uat.bc_company_guid(cf_company)
            resolved += resolve_failed_events(
                conn, [f"%companies({guid})/{e}(%"
                       for e in COVERS.get(entity, [entity])],
                started, modified_since)
    summary["failedEventsResolved"] = resolved
    return summary


def replay_failed_event(sql, event_id) -> dict:
    """Process one bc.FailedEvents row again, as the webhook would; resolve it."""
    cur = sql.conn.cursor()
    cur.execute("SELECT Payload FROM bc.FailedEvents WHERE Id = %s", (event_id,))
    row = cur.fetchone()
    if not row:
        return {"failedEventId": event_id, "result": "not found"}
    process_event(str(row[0]), sql)     # raises if it fails again
    cur = sql.conn.cursor()
    cur.execute("UPDATE bc.FailedEvents SET Status = 'Resolved', "
                "ResolvedOn = SYSUTCDATETIME() WHERE Id = %s", (event_id,))
    sql.conn.commit()
    return {"failedEventId": event_id, "result": "resolved"}


def dead_letter(raw_payload: str, error: Exception):
    """Save a failed event in bc.FailedEvents (with BC's reason); its Id."""
    conn = get_sql_connection()
    try:
        cursor = conn.cursor()
        cursor.execute(
            "INSERT INTO bc.FailedEvents (Payload, [Error], FailedOn, Status) "
            "OUTPUT INSERTED.Id "
            "VALUES (%s, %s, SYSUTCDATETIME(), 'Open')",
            (raw_payload, f"{error} :: {getattr(error, 'body', '') or ''}"),
        )
        row = cursor.fetchone()
        conn.commit()
        return row[0] if row else None
    finally:
        conn.close()


def process_event(raw_body: str, sql: SqlSession) -> None:
    item = json.loads(raw_body)
    change_type = item.get("changeType")
    resource = item.get("resource", "")

    if change_type == "collection":
        # >1000 records changed within 30s: BC sends a filter, not keys.
        # Run CfBackfill for the entity to catch up.
        logging.warning("Bulk change received - run a backfill. filter=%s",
                        resource)
        return

    company_id, entity, record_id = extract_company_entity_and_id(resource)
    if entity is None:
        logging.warning("Could not parse entity/id from resource: %s", resource)
        return

    if entity not in ENTITY_CONFIG and entity not in cf_direct.DIRECT_ENTITIES:
        # Surfaces loudly (dead letter) instead of silently dropping it.
        raise ValueError(f"No ENTITY_CONFIG entry for entity '{entity}' (resource={resource})")

    company_name = COMPANY_CONFIG.get(company_id)
    if company_name is None:
        raise ValueError(f"No BC_COMPANIES entry for company id '{company_id}' (resource={resource})")

    if entity in cf_direct.DIRECT_ENTITIES:
        cf_direct.handle_event(sql.conn, change_type, entity, company_id,
                               record_id)
    else:
        apply_stg_event(sql.conn, change_type, entity, record_id, resource,
                        company_id, company_name)


# Errors that go away when the same event is processed again a few seconds
# later: SQL Server deadlocks (1205) with other writers (users, the CF app,
# other events), and BC's "changed in the database between initial and JIT
# load" when a user is editing or posting that record at the same moment.
EVENT_ATTEMPTS = 3
TRANSIENT_ERRORS = ("deadlock", "jit load", "changed in the database")


def is_transient(ex: Exception) -> bool:
    text = f"{ex} {getattr(ex, 'body', '') or ''}".lower()
    return any(t in text for t in TRANSIENT_ERRORS)


@app.function_name(name="BcEventProcessor")
@app.event_hub_message_trigger(
    arg_name="events",
    event_hub_name="bc-ds-events",
    connection="EventHubConnection",
    cardinality="many",
)
def BcEventProcessor(events: List[func.EventHubEvent]) -> None:
    if isinstance(events, func.EventHubEvent):
        events = [events]

    sql = SqlSession()
    failures = []          # (FailedEvents Id, payload, error) for the ticket

    try:
        for event in events:
            raw = event.get_body().decode("utf-8")
            for attempt in range(1, EVENT_ATTEMPTS + 1):
                try:
                    process_event(raw, sql)
                    break
                except Exception as ex:
                    sql.reset()
                    if attempt < EVENT_ATTEMPTS and is_transient(ex):
                        # SQL deadlock or BC record changing while read:
                        # the same read/write a moment later normally works
                        logging.warning("Event attempt %d failed (transient), "
                                        "retrying: %s", attempt, ex)
                        time.sleep(3 * attempt)
                        continue
                    logging.exception("Failed to process event")
                    failures.append([None, raw, ex])
                    # dead_letter opens its own connection on purpose: the
                    # batch connection may be the thing that just broke.
                    failures[-1][0] = dead_letter(raw, ex)
                    break
    finally:
        sql.close()
        if failures:
            logging.warning("Batch of %d event(s) finished with %d failure(s)",
                            len(events), len(failures))
            dead_letter_ticket(failures)


def dead_letter_ticket(failures) -> None:
    """One ticket for the events of a batch that went to bc.FailedEvents."""
    lines = []
    for event_id, raw, ex in failures[:20]:
        try:
            item = json.loads(raw)
        except ValueError:
            item = {}
        lines.append(f"- FailedEvents Id {event_id}: {item.get('changeType')} "
                     f"{item.get('resource')}\n  Error: "
                     f"{ex} :: {getattr(ex, 'body', '') or ''}"[:600])
    if len(failures) > 20:
        lines.append(f"... and {len(failures) - 20} more in bc.FailedEvents")
    incident.raise_incident(
        "dead_letter",
        f"{len(failures)} BC event(s) failed to load into ContinuFlow",
        f"{len(failures)} BC change(s) could not be loaded into ContinuFlow "
        f"and were saved in bc.FailedEvents (Status 'Open').\n\n"
        + "\n".join(lines)
        + "\n\nNext step: fix the cause from the error, then replay each "
          "event with POST /api/cf/backfill?failedEventId=<Id> "
          "(L3 runbook, E3).")


# ---------------------------------------------------------------------------
# Renewal — Timer trigger
#   BC webhook subscriptions expire after ~3 days; this renews them every 12h.
#   One failing renewal doesn't block the others.
#
#   Which subscriptions are renewed:
#
#   1. BC_SUBSCRIPTION_IDS unset or empty  ->  AUTO (recommended).
#      Lists /subscriptions and renews every one whose notificationUrl points
#      at this Function App. Both companies' subscriptions are included -
#      subscriptions live at environment level, not under a company - and a
#      subscription you re-create picks up a new id with no setting to edit.
#
#   2. BC_SUBSCRIPTION_IDS set  ->  renews exactly those ids. Each value may be
#      one id or a list, so one entity can have a subscription per company:
#        {"vendors": ["<id-889>", "<id-890>"],
#         "purchaseOrders": ["<id-889>", "<id-890>"],
#         "items": "<single-id>"}
#
#   NOTE: no subscription is needed for purchaseOrderLines or
#   purchaseInvoiceLines — they ride on their parent document's subscription.
# ---------------------------------------------------------------------------


def _subscriptions_base() -> str:
    return (
        f"https://api.businesscentral.dynamics.com/v2.0/{os.environ['BC_TENANT_ID']}/"
        f"{os.environ['BC_ENVIRONMENT']}/api/v2.0/subscriptions"
    )


def _configured_subscription_ids() -> list[tuple[str, str]]:
    """BC_SUBSCRIPTION_IDS -> [(label, subscription_id)]. Accepts str or list values."""
    raw = json.loads(os.environ.get("BC_SUBSCRIPTION_IDS", "") or "{}")
    pairs: list[tuple[str, str]] = []
    for entity, value in raw.items():
        ids = value if isinstance(value, list) else [value]
        for sub_id in ids:
            if sub_id:
                pairs.append((entity, str(sub_id)))
    return pairs


def _our_subscriptions(base: str) -> list[dict]:
    """Every subscription whose notificationUrl points at this Function App."""
    rows = bc_get_all(base)
    host = (os.environ.get("BC_WEBHOOK_HOST")
            or os.environ.get("WEBSITE_HOSTNAME", "")).lower()
    if not host:
        logging.warning("WEBSITE_HOSTNAME not set - renewing every subscription "
                        "this app registration can see (%d).", len(rows))
        return rows
    return [r for r in rows if host in (r.get("notificationUrl") or "").lower()]


def _renew(base: str, sub: dict) -> dict | None:
    """
    PATCH one subscription. BC requires an If-Match header; "*" matches any
    version. BC re-validates notificationUrl (the receiver answers the
    validationToken handshake, as it did when the subscription was created).
    """
    body = {k: sub[k] for k in ("notificationUrl", "resource", "clientState")
            if sub.get(k)}
    return bc_request(
        "PATCH",
        f"{base}('{sub['subscriptionId']}')",
        json_body=body,
        etag="*",          # any version - no 412 if BC changed it since the list
        timeout=30,
    )


def _company_of(resource: str) -> str:
    m = re.search(r"companies\(([^)]+)\)", resource or "")
    return m.group(1) if m else "?"


@app.function_name(name="RenewBcSubscription")
@app.timer_trigger(schedule="0 0 */12 * * *", arg_name="timer", run_on_startup=False)
def RenewBcSubscription(timer: func.TimerRequest) -> None:
    base = _subscriptions_base()
    configured = _configured_subscription_ids()

    missing = 0
    problems = []          # one line per failed subscription, for the ticket
    if configured:
        targets = []
        for label, sub_id in configured:
            try:
                sub = bc_get(f"{base}('{sub_id}')", allow_404=True)
            except Exception as e:
                logging.exception("Failed to read %s subscription (%s)", label, sub_id)
                problems.append(f"- {label} {sub_id}: could not be read: {e}")
                missing += 1
                continue
            if sub is None:
                logging.error(
                    "%s subscription %s no longer exists in BC (expired or deleted). "
                    "Re-create it and update BC_SUBSCRIPTION_IDS.", label, sub_id)
                problems.append(f"- {label} {sub_id}: no longer exists in BC "
                                f"(expired or deleted) - re-create it")
                missing += 1
                continue
            targets.append((label, sub))
        mode = "BC_SUBSCRIPTION_IDS"
    else:
        try:
            subs = _our_subscriptions(base)
        except Exception as e:
            logging.exception("Failed to list BC subscriptions")
            renewal_ticket([f"- could not list the BC subscriptions: {e} "
                            f"{getattr(e, 'body', '') or ''}"])
            return
        targets = [((s.get("resource") or "").rsplit("/", 1)[-1], s) for s in subs]
        mode = "auto"

    if not targets and not missing:
        logging.warning("RenewBcSubscription (%s): nothing to renew.", mode)
        return

    if targets:
        try:
            url = targets[0][1]["notificationUrl"]
            requests.post(url + ("&" if "?" in url else "?") + "validationToken=warmpup", timeout=30)
        except Exception:
            logging.warning("Webhook receiver warmp-up call failed", exc_info=True)

    renewed, failed = 0, missing
    for label, sub in targets:
        sub_id = sub.get("subscriptionId")
        company = _company_of(sub.get("resource"))
        try:
            try:
                resp = _renew(base, sub) or {}
            except Exception as first:
                # e.g. BC's check of the webhook URL timed out: wait, retry once
                logging.warning("Renew %s subscription %s (company %s) failed, "
                                "retrying once: %s %s", label, sub_id, company,
                                first, getattr(first, "body", "") or "")
                time.sleep(5)
                resp = _renew(base, sub) or {}
            renewed += 1
            logging.info("Renewed %s subscription %s (company %s), new expiration: %s",
                         label, sub_id, company, resp.get("expirationDateTime"))
        except Exception as e:
            failed += 1
            logging.exception("Failed to renew %s subscription %s (company %s): %s",
                              label, sub_id, company, getattr(e, "body", "") or e)
            problems.append(f"- {label} {sub_id} (company {company}): "
                            f"{e} {getattr(e, 'body', '') or ''}"[:600])

    logging.info("RenewBcSubscription (%s): %d renewed, %d failed", mode, renewed, failed)
    if failed:
        renewal_ticket(problems)
        # Surfaces as a failed run in the portal / App Insights
        raise RuntimeError(f"{failed} subscription renewal(s) failed")


def renewal_ticket(problems) -> None:
    """One ticket per renewal run with failures."""
    incident.raise_incident(
        "renewal",
        f"{len(problems)} BC webhook subscription renewal(s) failed",
        "RenewBcSubscription could not renew these BC webhook subscriptions:"
        "\n\n" + "\n".join(problems)
        + "\n\nBC stops sending changes when a subscription expires (about "
          "3 days after its last renewal). The timer retries every 12 hours. "
          "Next step: run RenewBcSubscription on demand; if it fails again, "
          "re-create the subscription (L3 runbook, E1).")


# ---------------------------------------------------------------------------
# Invoice posting, PO and non-PO (ContinuFlow tables -> BC)
#
#   AP_DataConversions  STATUS='APPROVED', ERP_POST='N', client/company in
#                       scope
#     -> AP_DC_InvoiceHeader + AP_DC_GL_Details
#       -> BC purchaseInvoices + lines + dimensionSetLines
#     -> ERP_POST='P' (or 'E' once retries are used up)
#
# AP_POST_MODE 'draft': the invoice is created and ERP_POST is set, but a BC
# user reviews and posts it; 'post' posts it straight away.
# ---------------------------------------------------------------------------

@app.function_name(name="PostInvoices")
@app.timer_trigger(schedule=uat.POST_CRON, arg_name="timer",
                   run_on_startup=False)
def PostInvoices(timer: func.TimerRequest) -> None:
    sql = SqlSession()
    try:
        summary = invoice_poster.run_batch(sql.conn)
        if summary["picked"]:
            logging.info("Purchase Invoice run: %s", summary)
    except Exception:
        logging.exception("PostInvoices failed")
        raise
    finally:
        sql.close()


@app.route(route="ap/post-invoices", auth_level=func.AuthLevel.FUNCTION,
           methods=["POST"])
def PostInvoicesNow(req: func.HttpRequest) -> func.HttpResponse:
    """
    Manual trigger, for UAT.

      POST /api/ap/post-invoices                  every pending record
      POST /api/ap/post-invoices?recordId=12345   one record, ignoring
                                                  STATUS and ERP_POST
      POST /api/ap/post-invoices?limit=1          just the first pending one
    """
    record_id = req.params.get("recordId")
    limit = req.params.get("limit")

    sql = SqlSession()
    try:
        summary = invoice_poster.run_batch(
            sql.conn,
            limit=int(limit) if limit else None,
            record_id=int(record_id) if record_id else None,
        )
        return func.HttpResponse(json.dumps(summary, indent=2, default=str),
                                 status_code=200,
                                 mimetype="application/json")
    except Exception as e:
        logging.exception("PostNonPoInvoicesNow failed")
        return func.HttpResponse(
            json.dumps({"status": "error", "error": str(e)}, default=str),
            status_code=500, mimetype="application/json")
    finally:
        sql.close()


@app.route(route="ap/pending", auth_level=func.AuthLevel.FUNCTION,
           methods=["GET"])
def PendingInvoices(req: func.HttpRequest) -> func.HttpResponse:
    """Read-only: what the timer would pick up on its next run."""
    sql = SqlSession()
    try:
        rows = invoice_poster.pending_records(sql.conn)
        return func.HttpResponse(
            json.dumps({
                "clientId": uat.CLIENT_ID,
                "companyIds": uat.COMPANY_IDS,
                "status": uat.DC_STATUS,
                "erpPost": uat.DC_ERP_POST_PENDING,
                "postMode": uat.POST_MODE,
                "pending": rows,
            }, indent=2, default=str),
            status_code=200, mimetype="application/json")
    finally:
        sql.close()


# ---------------------------------------------------------------------------
# Backfill - re-read from BC and upsert into the ContinuFlow tables
#
# Direct loading means a dbo row is only as current as the last webhook that
# reached it. Use this after missed or dead-lettered events, or when a lookup
# value changed in BC (e.g. item category) without the PO itself changing.
#
#   POST /api/cf/backfill?entity=vendors
#   POST /api/cf/backfill?entity=purchaseOrders&modifiedSince=2026-10-01
#   POST /api/cf/backfill?entity=vendors&company=889
#   POST /api/cf/backfill?entity=items&company=889                 staging
#   POST /api/cf/backfill?entity=vendors&company=889&id=<BC id>    one record
#   POST /api/cf/backfill?failedEventId=<bc.FailedEvents.Id>       one failed event
#
# entity: vendors | purchaseOrders | purchaseReceipts, or a staging entity
# (accounts, dimensionValues, locations, items, purchaseInvoices). With id=:
# any entity, one record.
# The HTTP gateway cuts responses off after ~230s; use modifiedSince for the
# document entities, which also fetch every document's lines.
# ---------------------------------------------------------------------------

@app.route(route="cf/backfill", auth_level=func.AuthLevel.FUNCTION,
           methods=["POST"])
def CfBackfill(req: func.HttpRequest) -> func.HttpResponse:
    entity = req.params.get("entity")
    company = req.params.get("company")
    modified_since = req.params.get("modifiedSince")
    top = req.params.get("top")
    record_id = req.params.get("id")          # one BC record id
    failed_event_id = req.params.get("failedEventId")

    if failed_event_id:
        sql = SqlSession()
        try:
            summary = replay_failed_event(sql, int(failed_event_id))
            return func.HttpResponse(json.dumps(summary, default=str),
                                     status_code=200,
                                     mimetype="application/json")
        except Exception as e:
            logging.exception("CfBackfill failedEventId %s failed",
                              failed_event_id)
            return func.HttpResponse(
                json.dumps({"failedEventId": failed_event_id,
                            "result": "still failing", "error": str(e)},
                           default=str),
                status_code=500, mimetype="application/json")
        finally:
            sql.close()

    allowed = list(cf_direct.BACKFILL_ENTITIES) + STAGING_BACKFILL
    if record_id:
        allowed = sorted(cf_direct.DIRECT_ENTITIES | set(ENTITY_CONFIG))
    if entity not in allowed or (record_id and not company):
        return func.HttpResponse(
            json.dumps({"error": f"entity must be one of {allowed}"
                                 + ("; company is required with id"
                                    if record_id else "")}),
            status_code=400, mimetype="application/json")

    sql = SqlSession()
    try:
        if record_id:
            started = _utcnow()
            summary = {"entity": entity, "company": int(company),
                       "id": record_id,
                       "result": sync_one(sql.conn, entity, int(company),
                                          record_id)}
            guid = uat.bc_company_guid(int(company))
            summary["failedEventsResolved"] = resolve_failed_events(
                sql.conn, [f"%companies({guid})/{entity}({record_id})%"],
                started)
        else:
            summary = run_backfill(
                sql.conn, entity,
                company_ids=[int(company)] if company else None,
                modified_since=modified_since,
                top=int(top) if top else None,
            )
        return func.HttpResponse(json.dumps(summary, indent=2, default=str),
                                 status_code=200,
                                 mimetype="application/json")
    except Exception as e:
        logging.exception("CfBackfill failed")
        return func.HttpResponse(
            json.dumps({"status": "error", "error": str(e)}, default=str),
            status_code=500, mimetype="application/json")
    finally:
        sql.close()


#---------------------------------------------------------------------------
#PO Refresh. BC doesn't change the PO header when posting an invoice or 
#receipt updates the PO lines' invoiced / received quantities. This re-reads
#every PO in BC, with its lines, and updates AP_DC_purchaseOrder
#---------------------------------------------------------------------------

@app.function_name(name = "RefreshPurchaseOrders")
@app.timer_trigger(schedule="0 15 * * * *", arg_name="timer", run_on_startup=False)
def RefreshPurchaseOrders(timer:func.TimerRequest) -> None:
    sql = SqlSession()
    try:
        summary = run_backfill(sql.conn, "purchaseOrders")
        logging.info("RefreshPurchaseOrders: %s", summary)
    finally:
        sql.close()

# ---------------------------------------------------------------------------
# Invoice status refresh - hourly at :45. Paying a posted invoice in BC
# (Open -> Paid) doesn't change the invoice record, so no webhook comes.
# Per company: adds/updates BC's Open invoices that the table doesn't show
# as Open, then re-reads every row still shown as Open that BC no longer
# lists as Open (now Paid, Canceled, ...).
# ---------------------------------------------------------------------------

@app.function_name(name="RefreshInvoiceStatus")
@app.timer_trigger(schedule="0 45 * * * *", arg_name="timer", run_on_startup=False)
def RefreshInvoiceStatus(timer: func.TimerRequest) -> None:
    sql = SqlSession()
    try:
        for cf_company in uat.COMPANY_IDS:
            guid = uat.bc_company_guid(cf_company)
            url = f"{BC_API_BASE}/api/v2.0/companies({guid})/purchaseInvoices"
            open_in_bc = {str(i["id"]).lower(): i for i in bc_get_all(
                f"{url}?$filter=status eq 'Open'", timeout=BC_HTTP_TIMEOUT)}

            cur = sql.conn.cursor()
            cur.execute("SELECT id, status FROM dbo.ap_dc_invoicePaymentStatus "
                        "WHERE company_id = %s", (cf_company,))
            in_table = {str(r[0]).lower(): str(r[1] or "") for r in cur.fetchall()}

            added = changed = 0
            for inv_id, inv in open_in_bc.items():
                if in_table.get(inv_id, "").lower() != "open":
                    cf_direct.upsert_invoice_status(sql.conn, guid, inv)
                    added += 1
            for inv_id, status in in_table.items():
                if status.lower() == "open" and inv_id not in open_in_bc:
                    inv = bc_get(f"{url}({inv_id})", allow_404=True,
                                 timeout=BC_HTTP_TIMEOUT)
                    if inv:
                        cf_direct.upsert_invoice_status(sql.conn, guid, inv)
                    else:
                        cf_direct.delete_invoice_status(sql.conn, guid, inv_id)
                    changed += 1
            logging.info("RefreshInvoiceStatus %s: %s open in BC, %s now open, "
                         "%s no longer open", cf_company, len(open_in_bc),
                         added, changed)
            
        # CF records at 'E' whose BC invoice has since been posted in BC
        marked = invoice_poster.mark_posted_in_bc(sql.conn)
        logging.info("RefreshInvoiceStatus: %s CF record(s) set to posted", marked)
    finally:
        sql.close()

# ---------------------------------------------------------------------------
# Health check - every 15 min, read-only. Logs "HEALTHCHECK A3/A4/A5 ..."
# warnings that the Azure Monitor alerts fire on.
# ---------------------------------------------------------------------------

@app.function_name(name="IntegrationHealthCheck")
@app.timer_trigger(schedule="0 */15 * * * *", arg_name="timer", run_on_startup=False)
def IntegrationHealthCheck(timer: func.TimerRequest) -> None:
    sql = SqlSession()
    try:
        health_check.run(sql.conn)
    finally:
        sql.close()


# ---------------------------------------------------------------------------
# Weekly refresh, Sundays (UTC) - catches anything a webhook missed, and
# resolves that entity's failed events. Away from the hourly PO refresh (:15).
# Run one on demand: POST /admin/functions/<name> with the _master key.
# ---------------------------------------------------------------------------

def _last_8_days() -> str:
    """Date 8 days ago, for 'changed since' refreshes of large entities."""
    return (date.today() - timedelta(days=8)).isoformat()


@app.function_name(name="RefreshVendors")
@app.timer_trigger(schedule="0 30 3 * * 0", arg_name="timer", run_on_startup=False)
def RefreshVendors(timer: func.TimerRequest) -> None:
    sql = SqlSession()
    try:
        logging.info("RefreshVendors: %s", run_backfill(sql.conn, "vendors"))
    finally:
        sql.close()


@app.function_name(name="RefreshReceipts")
@app.timer_trigger(schedule="0 30 4 * * 0", arg_name="timer", run_on_startup=False)
def RefreshReceipts(timer: func.TimerRequest) -> None:
    sql = SqlSession()
    try:
        logging.info("RefreshReceipts: %s",
                     run_backfill(sql.conn, "purchaseReceipts",
                                  modified_since=_last_8_days()))
    finally:
        sql.close()


@app.function_name(name="RefreshStaging")
@app.timer_trigger(schedule="0 30 5 * * 0", arg_name="timer", run_on_startup=False)
def RefreshStaging(timer: func.TimerRequest) -> None:
    sql = SqlSession()
    failed = []
    try:
        for entity in STAGING_BACKFILL:
            try:
                summary = run_backfill(
                    sql.conn, entity,
                    modified_since=_last_8_days()
                    if entity in ("items", "purchaseInvoices") else None)
                logging.info("RefreshStaging %s: %s", entity, summary)
            except Exception:
                failed.append(entity)
                logging.exception("RefreshStaging %s failed", entity)
                sql.reset()
    finally:
        sql.close()
    if failed:
        raise RuntimeError(f"RefreshStaging failed for {failed}")

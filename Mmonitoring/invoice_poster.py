"""
ContinuFlow tables -> Business Central: invoice posting.

AP_DataConversions.INVOICE_TYPE picks the path (run_batch):
  'PO'                      process_po_record - receipt lines GRN by GRN
                                                (getReceiptLines, Qty. to
                                                Match, item charge
                                                assignment) + GL variance
  anything else ('NON PO')  process_record    - Account lines

    AP_DataConversions   CLIENT_ID / COMPANY_ID in scope,
                         STATUS = 'APPROVED', ERP_POST = 'N'
        -> AP_DC_InvoiceHeader   (one header per RECORD_ID)
        -> AP_DC_GL_Details      (every row is an invoice line;
                                  COST_CENTER and DIVISION are dimensions)
           + mst_divisions       (DIVISION = UIDivision -> DivisionValue)
            -> BC purchaseInvoices + purchaseInvoiceLines
               + dimensionSetLines for COST CENTER / DIVISION
               + invoice PDF + posting description
        -> ERP_POST = 'P' (posted) / 'E' (retries used up)

Retries are safe. Every BC identifier is written to bc.InvoicePostLog the
moment it exists, so a retry resumes the half-built invoice instead of
creating a second one.
"""
import json
import logging
import re

import requests

import cf_direct
import client_alert
import incident
import uat_config as cfg
from bc_http import BcError, bc_get, bc_request

log = logging.getLogger("invoice_poster")

GUID_RE = re.compile(r"^[0-9a-fA-F]{8}-([0-9a-fA-F]{4}-){3}[0-9a-fA-F]{12}$")


class Held(Exception):
    """Needs a person (missing or wrong data)."""


def _rows(cursor):
    """Rows as dicts, column names upper-cased (Description -> DESCRIPTION)."""
    cols = [c[0].upper() for c in cursor.description]
    return [dict(zip(cols, r)) for r in cursor.fetchall()]


def _text(v):
    """Trimmed string, or None when empty."""
    v = str(v).strip() if v is not None else ""
    return v or None


# ---------------------------------------------------------------------------
# Shared by both invoice types
# ---------------------------------------------------------------------------

def pending_records(conn, limit=None) -> list[dict]:
    """Approved, not yet posted, in scope - PO and non-PO."""
    cur = conn.cursor()
    cur.execute(
        f"""
        SELECT TOP (%s) dc.RECORD_ID, dc.CLIENT_ID, dc.COMPANY_ID,
                        dc.DOC_NO, dc.INVOICE_TYPE, dc.STATUS, dc.ERP_POST
        FROM dbo.AP_DataConversions dc
        WHERE {cfg.company_scope_sql('dc')}
        AND ( (dc.STATUS = 'APPROVED'  AND dc.ERP_POST = 'N')
        OR (dc.STATUS = 'MANUALLY_WORKED' AND dc.ERP_POST = 'D'))
        ORDER BY dc.RECORD_ID
        """,
        (limit or cfg.BATCH_SIZE,),
    )
    return _rows(cur)


def start_attempt(conn, dc):
    """
    (attempt number, step) for one record. step(name, outcome, ...) writes
    one bc.InvoicePostLog row (LoggedAt defaults to UTC).
    """
    cur = conn.cursor()
    cur.execute("SELECT ISNULL(MAX(Attempt), 0) + 1 FROM bc.InvoicePostLog "
                "WHERE RecordId = %s", (dc["RECORD_ID"],))
    attempt = int(cur.fetchone()[0])

    def step(name, outcome, detail=None, inv_id=None, inv_no=None):
        conn.cursor().execute(
            """
            INSERT INTO bc.InvoicePostLog
                (RecordId, ClientId, CompanyId, Attempt, Step, Outcome, Detail,
                 BcInvoiceId, BcInvoiceNumber)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)
            """,
            (dc["RECORD_ID"], dc["CLIENT_ID"], dc["COMPANY_ID"], attempt, name,
             outcome, str(detail or "")[:4000], inv_id, inv_no))
        conn.commit()

    return attempt, step


def load_invoice(conn, dc):
    """
    (header, lines). Lines carry DIVISION matched to mst_divisions.UIDivision
    for this client/company: MST_DIVISION_VALUE and MST_LOCATION_ID. OUTER
    APPLY + TOP 1, so a line with no match keeps its row and a duplicate in
    mst_divisions never duplicates a line.
    """
    cur = conn.cursor()
    cur.execute("SELECT TOP 1 * FROM dbo.AP_DC_InvoiceHeader "
                "WHERE RECORD_ID = %s ORDER BY ID DESC", (dc["RECORD_ID"],))
    header = (_rows(cur) or [None])[0]

    cur.execute(
        """
        SELECT g.*, d.DivisionValue AS MST_DIVISION_VALUE,
               d.locationId AS MST_LOCATION_ID
        FROM dbo.AP_DC_GL_Details g
        OUTER APPLY (
            SELECT TOP 1 m.DivisionValue, m.locationId
            FROM dbo.mst_divisions m
            WHERE m.CLIENT_ID = %s AND m.COMPANY_ID = %s
              AND m.UIDivision = g.DIVISION
            ORDER BY m.DivisionValue
        ) d
        WHERE g.RECORD_ID = %s
        ORDER BY g.SERIAL_NO, g.ID
        """,
        (dc["CLIENT_ID"], dc["COMPANY_ID"], dc["RECORD_ID"]))
    return header, _rows(cur)


def resume_invoice_id(conn, record_id, api):
    """
    The BC invoice an earlier attempt created, so a retry never makes a
    second. None if there isn't one, or a BC user has since deleted that
    draft - a new invoice is then created.
    """
    cur = conn.cursor()
    cur.execute(
        """
        SELECT TOP 1 BcInvoiceId FROM bc.InvoicePostLog
        WHERE RecordId = %s AND Step = 'create_header' AND Outcome = 'ok'
          AND BcInvoiceId IS NOT NULL
        ORDER BY LogId DESC
        """, (record_id,))
    row = cur.fetchone()
    if not (row and row[0]):
        return None
    invoice_id = str(row[0])
    if bc_get(f"{api}/purchaseInvoices({invoice_id})", allow_404=True,
              timeout=cfg.BC_HTTP_TIMEOUT) is None:
        logging.warning("RECORD_ID %s: draft %s from an earlier attempt is "
                        "gone in BC - creating a new invoice",
                        record_id, invoice_id)
        return None
    return invoice_id

def link_invoice_status(conn, bc_guid, invoice, record_id) -> None:
    """
    Row in dbo.ap_dc_invoicePaymentStatus linking the new BC invoice to its
    CF record. Never fails the posting: the purchaseInvoices webhook adds the
    row anyway, and the repair SQL fills a missing record_id from
    bc.InvoicePostLog.
    """
    try:
        cf_direct.upsert_invoice_status(conn, bc_guid, invoice, record_id)
    except Exception:
        log.exception("Could not write ap_dc_invoicePaymentStatus for "
                      "record %s", record_id)


def header_references(post_desc: str, is_po: bool) -> dict:
    """
    The custom API fields set with the posting description:
      yourReference  - the posting description (PO and non-PO)
      vendorOrderNo  - PO only: the P part of 'P726391723/G349923498', or the
                       whole description if it has no P part
    Both are 35 characters at most in BC, so longer values are cut.
    """
    fields = {"yourReference": post_desc[:35]}
    if is_po:
        p_part = next((t.strip() for t in post_desc.split("/")
                       if t.strip().upper().startswith("P")), post_desc)
        fields["vendorOrderNo"] = p_part[:35]
    return fields


def resolve_account(conn, client_id, company_id, gl_code, bc_guid):
    """
    GLCODE (e.g. 61000) -> BC account id, from COA_Master_SAP for THIS
    client and company (the same number has a different id per company).
    Falls back to BC when COA_Master_SAP has no usable row. Two different ids
    for one code is ambiguous, so the invoice is held rather than guessing.
    """
    code = str(gl_code or "").strip()
    if not code:
        return None, "no GLCODE on the line"

    cur = conn.cursor()
    cur.execute(
        """
        SELECT DISTINCT ACCOUNT_NUMBER
        FROM dbo.COA_Master_SAP
        WHERE CLIENT_ID = %s AND COMPANY_ID = %s AND ACCOUNT_CODE = %s
          AND ACCOUNT_NUMBER IS NOT NULL
        """,
        (client_id, company_id, code),
    )
    ids = {str(r[0]).strip() for r in cur.fetchall()
           if r[0] and GUID_RE.match(str(r[0]).strip())}

    if len(ids) == 1:
        return ids.pop(), None
    if len(ids) > 1:
        return None, (f"G/L {code} has {len(ids)} different BC ids in "
                      f"COA_Master_SAP for company {company_id}: "
                      f"{sorted(ids)}")

    url = (f"{cfg.BC_API_BASE}/companies({bc_guid})/accounts"
           f"?$filter=number eq '{code.replace(chr(39), chr(39) * 2)}'")
    vals = (bc_get(url, timeout=cfg.BC_HTTP_TIMEOUT) or {}).get("value", [])
    if vals:
        return vals[0]["id"], None

    return None, (f"G/L account {code} not found for company {company_id} "
                  f"in COA_Master_SAP or in BC")


def post_dimensions(api, invoice_id, line_id, l, step) -> None:
    """COST CENTER and DIVISION (mst_divisions value, else the line's own)."""
    division = _text(l.get("MST_DIVISION_VALUE")) or _text(l.get("DIVISION"))
    for enabled, code, value in (
        (cfg.POST_COST_CENTER, cfg.COST_CENTER_DIMENSION_CODE,
         _text(l.get("COST_CENTER"))),
        (cfg.POST_DIVISION, cfg.DIVISION_DIMENSION_CODE, division),
    ):
        if not enabled:
            continue
        if not value:
            step(f"dim_{code}", "skipped", "no value on the line")
            continue
        try:
            bc_request("POST", f"{api}/purchaseInvoices({invoice_id})"
                       f"/purchaseInvoiceLines({line_id})/dimensionSetLines",
                       json_body={"code": code, "valueCode": value},
                       timeout=cfg.BC_HTTP_TIMEOUT)
            step(f"dim_{code}", "ok", f"{code} = {value}")
        except BcError as e:
            step(f"dim_{code}", "error", f"{code} = {value}: {e.body or e}")
            if cfg.DIMENSION_FAILURE_IS_FATAL:
                raise Held(f"dimension {code} = {value} rejected by BC: "
                           f"{e.body or e}")


def attach_invoice_pdf(bc_guid, invoice_id, record_id, step) -> None:
    """Invoice PDF from the ContinuFlow API onto the BC invoice (once)."""
    invoice_url = (f"{cfg.BC_API_BASE}/companies({bc_guid})"
                   f"/purchaseInvoices({invoice_id})")
    base = f"{invoice_url}/documentAttachments"
    if (bc_get(base, timeout=cfg.BC_HTTP_TIMEOUT) or {}).get("value"):
        step("attachment", "skipped", "already attached")
        return

    invoice = bc_get(invoice_url, timeout=cfg.BC_HTTP_TIMEOUT) or {}
    filename = f"{invoice.get('number')}.pdf"

    # ContinuFlow API: login -> signed URL -> file
    login = requests.post(cfg.CF_API_LOGIN_URL, timeout=60, json={
        "loginBody": {"Source": "m2m",
                      "UserName": cfg.CF_API_USERNAME,
                      "Password": cfg.CF_API_PASSWORD}})
    login.raise_for_status()
    # token = login.json()["token"]["token"]
    token = login.json()["token"]
    r = requests.get(cfg.CF_API_FILE_URL.format(record_id=record_id),
                     headers={"Authorization": f"Bearer {token}"}, timeout=60)
    r.raise_for_status()
    file = requests.get(r.json()["signedUrl"], timeout=60)
    file.raise_for_status()
    content = file.content

    att = bc_request("POST", base, timeout=cfg.BC_HTTP_TIMEOUT, json_body={
        "fileName": filename,
        "parentType": "Purchase_x0020_Invoice",
        "parentId": invoice_id})
    bc_request("PATCH", f"{base}({att['id']})/attachmentContent",
               data=content, etag="*", timeout=cfg.BC_HTTP_TIMEOUT)
    step("attachment", "ok", f"{filename}, {len(content)} bytes")


def write_audit_trail(conn, record_id, comments, changes) -> None:
    """
    One row in the CF team's dbo.AP_AuditTrails (CREATED_ON in UTC).
    Never raises: ERP_POST is already committed when this runs, and a failed
    audit insert must not turn a posted invoice into a retry.
    """
    try:
        cur = conn.cursor()
        cur.execute(
            """
            INSERT INTO dbo.AP_AuditTrails
                ([DESCRIPTION], [APPROVED_BY], [COMMENTS], [CREATED_BY],
                 [CREATED_ON], [LASTMODIFIED_BY], [LASTMODIFIED_ON],
                 [RECORD_ID], [ASSIGNED_TO], [CHANGES])
            VALUES (%s, %s, %s, NULL,
                    CAST(SYSUTCDATETIME() AS smalldatetime),
                    NULL, NULL, %s, NULL, %s)
            """,
            (cfg.AUDIT_DESCRIPTION[:cfg.AUDIT_DESCRIPTION_MAX],
             cfg.AUDIT_USER_ID,
             str(comments)[:cfg.AUDIT_COMMENTS_MAX] if comments else None,
             record_id,
             str(changes)[:cfg.AUDIT_CHANGES_MAX] if changes else None),
        )
        conn.commit()
    except Exception:
        log.exception("Could not write AP_AuditTrails row for record %s",
                      record_id)
        try:
            conn.rollback()
        except Exception:
            pass


def mark_posted(conn, record_id, invoice_ref) -> None:
    """ERP_POST -> done, then the CF audit row."""
    cur = conn.cursor()
    cur.execute("UPDATE dbo.AP_DataConversions "
                "SET ERP_POST = %s, ERP_ERROR = NULL WHERE RECORD_ID = %s",
                (cfg.DC_ERP_POST_DONE, record_id))
    conn.commit()
    write_audit_trail(conn, record_id,
                      cfg.AUDIT_POSTED_COMMENTS.format(invoice_number=invoice_ref),
                      cfg.AUDIT_POSTED_CHANGES)


# BC purchase invoice statuses that mean "posted" (Draft / In Review aren't)
POSTED_STATUSES = ("Open", "Paid", "Canceled", "Corrective")


def mark_posted_in_bc(conn, invoice_id=None) -> int:
    """
    CF records at ERP_POST 'E' whose BC invoice a user has since posted in
    BC -> 'P', as a normal post does: ERP_ERROR cleared, the posted audit row
    with the posted number, and a 'posted_in_bc' step in bc.InvoicePostLog.
    Only 'E': records at 'N' are still the posting run's. invoice_id limits it
    to one BC invoice (webhook); None checks every record (hourly).
    """
    cur = conn.cursor()
    cur.execute(
        f"""
        SELECT dc.RECORD_ID, dc.CLIENT_ID, dc.COMPANY_ID, s.id, s.number
        FROM dbo.AP_DataConversions dc
        JOIN dbo.ap_dc_invoicePaymentStatus s ON s.record_id = dc.RECORD_ID
        WHERE {cfg.company_scope_sql('dc')}
          AND dc.ERP_POST = %s
          AND s.status IN ({", ".join("%s" for _ in POSTED_STATUSES)})
        """ + (" AND s.id = %s" if invoice_id else ""),
        (cfg.DC_ERP_POST_FAILED, *POSTED_STATUSES)
        + ((invoice_id,) if invoice_id else ()))
    rows = cur.fetchall()

    marked = 0
    for record_id, client_id, company_id, bc_id, number in rows:
        cur = conn.cursor()
        cur.execute("UPDATE dbo.AP_DataConversions "
                    "SET ERP_POST = %s, ERP_ERROR = NULL "
                    "WHERE RECORD_ID = %s AND ERP_POST = %s",
                    (cfg.DC_ERP_POST_DONE, record_id, cfg.DC_ERP_POST_FAILED))
        changed = cur.rowcount
        conn.commit()
        if not changed:
            continue
        _, step = start_attempt(conn, {"RECORD_ID": record_id,
                                       "CLIENT_ID": client_id,
                                       "COMPANY_ID": company_id})
        step("posted_in_bc", "ok",
             f"posted in BC as {number} outside the integration; "
             f"ERP_POST set to {cfg.DC_ERP_POST_DONE}",
             inv_id=str(bc_id), inv_no=number)
        write_audit_trail(conn, record_id,
                          cfg.AUDIT_POSTED_COMMENTS.format(invoice_number=number),
                          cfg.AUDIT_POSTED_CHANGES)
        log.info("RECORD_ID %s: posted in BC as %s - ERP_POST set to %s",
                 record_id, number, cfg.DC_ERP_POST_DONE)
        marked += 1
    return marked

def invoice_ticket(conn, record_id, attempt, status, reason, detail) -> None:
    """Ticket for an invoice whose retries are used up (now ERP_POST 'E')."""
    doc_no = invoice_type = None
    try:
        cur = conn.cursor()
        cur.execute("SELECT DOC_NO, INVOICE_TYPE FROM dbo.AP_DataConversions "
                    "WHERE RECORD_ID = %s", (record_id,))
        row = cur.fetchone()
        if row:
            doc_no, invoice_type = row
    except Exception:
        log.warning("DOC_NO not read for the ticket of record %s", record_id,
                    exc_info=True)
    incident.raise_incident(
        "invoice",
        f"Invoice posting failed - RECORD_ID {record_id} ({doc_no})",
        f"Invoice posting to Business Central failed {attempt} times and has "
        f"stopped (ERP_POST = '{cfg.DC_ERP_POST_FAILED}').\n\n"
        f"RECORD_ID: {record_id}\nDOC_NO: {doc_no}\n"
        f"Invoice type: {invoice_type}\nFailure type: {status}\n"
        f"Reason: {reason}\n\nDetail: {detail[:1500]}\n\n"
        "Next step: fix the cause in ContinuFlow or BC, then repost it from "
        "ContinuFlow. Full step log: bc.InvoicePostLog for this RECORD_ID "
        "(L3 runbook, E5-E7).")

def client_failure_alert(conn, record_id, status, reason, step) -> None:
    """Email the client helpdesk (and internal copies) about a failed invoice."""
    info = {"RECORD_ID": record_id}
    try:
        cur = conn.cursor()
        cur.execute(
            """
            SELECT dc.DOC_NO, dc.INVOICE_TYPE, h.VEND_CODE, h.INVOICE_NUMBER,
                   h.INVOICE_DATE, v.BP_NAME
            FROM dbo.AP_DataConversions dc
            OUTER APPLY (SELECT TOP 1 VEND_CODE, INVOICE_NUMBER, INVOICE_DATE
                         FROM dbo.AP_DC_InvoiceHeader
                         WHERE RECORD_ID = dc.RECORD_ID ORDER BY ID DESC) h
            OUTER APPLY (SELECT TOP 1 BP_NAME FROM dbo.Mst_Vendors
                         WHERE CLIENT_ID = dc.CLIENT_ID
                           AND COMPANY_ID = dc.COMPANY_ID
                           AND BP_CODE = h.VEND_CODE) v
            WHERE dc.RECORD_ID = %s
            """, (record_id,))
        row = cur.fetchone()
        if row:
            info.update(zip(["DOC_NO", "INVOICE_TYPE", "VEND_CODE",
                             "INVOICE_NUMBER", "INVOICE_DATE", "VENDOR_NAME"],
                            row))
    except Exception:
        log.warning("Invoice details not read for the client alert of record "
                    "%s", record_id, exc_info=True)
    result = client_alert.send_invoice_failure(info, status, reason)
    try:
        step("client_alert",
             "ok" if result.startswith("sent") and "NOT sent" not in result
             else "skipped" if result.startswith("skipped") else "error",
             result)
    except Exception:
        log.warning("client_alert step not logged for record %s", record_id,
                    exc_info=True)


def mark_failed(conn, record_id, attempt, e, step) -> dict:
    """
    Log the failure, latest error to ERP_ERROR (shows in the ContinuFlow UI)
    and the CF audit row. After MAX_ATTEMPTS, ERP_POST goes to the failed
    marker so the timer stops retrying.
    """
    comment = None      # the audit trail shows BC's own message only

    if isinstance(e, Held):
        status, message = "held", f"HELD: {e}"
        step("held", "held", str(e))
        log.warning("Record %s held: %s", record_id, e)
    elif isinstance(e, BcError):
        status, message = "bc_error", f"{e} :: {e.body}"
        step("bc_error", "error", message)
        try:
            comment = json.loads(e.body)["error"]["message"]
        except Exception:
            comment = (f"Business Central returned HTTP {e.status}" if e.status
                       else "Business Central could not be reached")
        comment = re.sub(r"\s*CorrelationId:\s*[\w-]+\.?", "", comment).strip()
        log.exception("Record %s BC error", record_id)
    else:
        status, message = "error", str(e)
        step("error", "error", message)
        log.exception("Record %s failed", record_id)

    exhausted = attempt >= cfg.MAX_ATTEMPTS
    #new_state = cfg.DC_ERP_POST_FAILED if exhausted else cfg.DC_ERP_POST_PENDING
    cur = conn.cursor()
    #cur.execute("UPDATE dbo.AP_DataConversions "
    #            "SET ERP_ERROR = %s, ERP_POST = %s WHERE RECORD_ID = %s",
    #            (f"[attempt {attempt}] {message}"[:199], new_state, record_id))
    cur.execute("UPDATE dbo.AP_DataConversions "
                "SET ERP_ERROR = %s, "
                "    ERP_POST = CASE WHEN %s = 1 THEN %s ELSE ERP_POST END "
                "WHERE RECORD_ID = %s",
                (f"[attempt {attempt}] {message}"[:199], int(exhausted),
                 cfg.DC_ERP_POST_FAILED, record_id))
    conn.commit()
    write_audit_trail(
        conn, record_id, cfg.AUDIT_FAILED_COMMENTS.format(message=comment or message),
        cfg.AUDIT_FAILED_CHANGES if exhausted else cfg.AUDIT_RETRY_CHANGES)
    
    if exhausted:
        invoice_ticket(conn, record_id, attempt, status, comment or message,
                       message)
        client_failure_alert(conn, record_id, status, comment or message, step)

    return {"recordId": record_id, "status": status, "error": message,
            "attempt": attempt, "retriesExhausted": exhausted}


# ---------------------------------------------------------------------------
# NON PO invoice - Account lines
# ---------------------------------------------------------------------------

def process_record(conn, dc: dict) -> dict:
    record_id = dc["RECORD_ID"]
    attempt, step = start_attempt(conn, dc)

    try:
        bc_guid = cfg.bc_company_guid(dc["COMPANY_ID"])
        api = f"{cfg.BC_API_BASE}/companies({bc_guid})"

        header, lines = load_invoice(conn, dc)
        if header is None:
            raise Held(f"no AP_DC_InvoiceHeader row for RECORD_ID {record_id}")
        step("load", "ok",
             f"header ID {header.get('ID')}, {len(lines)} line(s) to post")
        if not lines:
            raise Held("no AP_DC_GL_Details rows for this record")

        # ---- resolve every account before creating anything -------------
        accounts = []
        for l in lines:
            account_id, err = resolve_account(conn, dc["CLIENT_ID"],
                                              dc["COMPANY_ID"],
                                              l.get("GLCODE"), bc_guid)
            if err:
                raise Held(f"line SERIAL_NO {l.get('SERIAL_NO')}: {err}")
            accounts.append(account_id)
        step("resolve_accounts", "ok", f"{len(accounts)} account(s)")

        # ---- header (resume if a previous attempt made one) -------------
        invoice_id = resume_invoice_id(conn, record_id, api)
        if invoice_id:
            step("create_header", "skipped",
                 f"resuming invoice {invoice_id} from an earlier attempt",
                 inv_id=invoice_id)
            # a repost may come with a changed posting date
            if header.get("POSTING_DATE"):
                posting_date = str(header["POSTING_DATE"])[:10]
                bc_request("PATCH", f"{api}/purchaseInvoices({invoice_id})",
                           json_body={"postingDate": posting_date}, etag="*",
                           timeout=cfg.BC_HTTP_TIMEOUT)
                step("update_header", "ok", f"postingDate = {posting_date}",
                     inv_id=invoice_id)
        else:
            body = {"vendorNumber": str(header.get("VEND_CODE") or "").strip()}
            if header.get("INVOICE_NUMBER"):
                body["vendorInvoiceNumber"] = str(header["INVOICE_NUMBER"])
            if header.get("INVOICE_DATE"):
                body["invoiceDate"] = str(header["INVOICE_DATE"])[:10]
            if header.get("POSTING_DATE"):
                body["postingDate"] = str(header["POSTING_DATE"])[:10]
            if header.get("CURRENCY"):
                body["currencyCode"] = "USD"
            if not body["vendorNumber"]:
                raise Held("VEND_CODE is empty on AP_DC_InvoiceHeader")

            created = bc_request("POST", f"{api}/purchaseInvoices",
                                 json_body=body, timeout=cfg.BC_HTTP_TIMEOUT)
            invoice_id = created["id"]
            step("create_header", "ok", str(body),
                 inv_id=invoice_id, inv_no=created.get("number"))
            link_invoice_status(conn, bc_guid, created, record_id)

        # ---- lines + dimensions (skip lines an earlier attempt made) ----
        lines_url = f"{api}/purchaseInvoices({invoice_id})/purchaseInvoiceLines"
        existing = (bc_get(lines_url, timeout=cfg.BC_HTTP_TIMEOUT)
                    or {}).get("value", [])

        for idx, l in enumerate(lines):
            if idx < len(existing):
                continue
            new_line = bc_request("POST", lines_url, json_body={
                "lineType": "Account",
                "accountId": accounts[idx],
                #"description": str(l.get("GL_DESCR") or "")[:100],
                "description": str(_text(l.get("DESCRIPTION")) or l.get("GL_DESCR") or "")[:100],
                "quantity": 1,
                "unitCost": float(l.get("AMOUNT") or 0),
            }, timeout=cfg.BC_HTTP_TIMEOUT)
            step(f"line_{l.get('SERIAL_NO') or idx + 1}", "ok",
                 f"GL {l.get('GLCODE')} requested {l.get('AMOUNT')} "
                 f"stored {(new_line or {}).get('unitCost')}")
            post_dimensions(api, invoice_id, new_line["id"], l, step)

        # ---- invoice PDF ------------------------------------------------
        attach_invoice_pdf(bc_guid, invoice_id, record_id, step)

        # ---- posting description (client's custom API) ------------------
        post_desc = str(header["DESCRIPTION"])
        if cfg.CUSTOM_API_BASE:
            body = {cfg.POSTING_DESC_FIELD: post_desc,
                    **header_references(post_desc, is_po=False)}
            bc_request("PATCH", f"{cfg.CUSTOM_API_BASE}/companies({bc_guid})"
                       f"/{cfg.CUSTOM_INVOICE_ENTITY}({invoice_id})",
                       json_body=body,
                       etag="*", timeout=cfg.BC_HTTP_TIMEOUT)
            step("posting_description", "ok", str(body))
        else:
            step("posting_description", "skipped", "BC_CUSTOM_API_PATH not set")

        invoice = bc_get(f"{api}/purchaseInvoices({invoice_id})",
                         timeout=cfg.BC_HTTP_TIMEOUT) or {}
        number = invoice.get("number")

        # ---- post, or leave as a draft ----------------------------------
        #if cfg.POST_MODE == "post":
        if cfg.POST_MODE == "post":
            bc_request("POST", f"{api}/purchaseInvoices({invoice_id})"
                       f"/Microsoft.NAV.post", timeout=cfg.BC_HTTP_TIMEOUT)
            step("post_invoice", "ok", number, inv_id=invoice_id, inv_no=number)
            outcome = "posted"
        else:
            step("post_invoice", "skipped",
                 "AP_POST_MODE=draft - a BC user reviews and posts",
                 inv_id=invoice_id, inv_no=number)
            outcome = "draft_created"

        mark_posted(conn, record_id, number or invoice_id)
        step("erp_post", "ok", f"ERP_POST set to {cfg.DC_ERP_POST_DONE}")

        return {"recordId": record_id, "invoiceType": "NON PO",
                "status": outcome, "invoiceId": invoice_id,
                "invoiceNumber": number, "lines": len(lines),
                "totalAmountExcludingTax":
                    invoice.get("totalAmountExcludingTax")}

    except Exception as e:
        return mark_failed(conn, record_id, attempt, e, step)


# ---------------------------------------------------------------------------
# PO invoice
#   for each GRN (receipt):
#     inner loop 1: charge line first, then the item lines (client's
#                   getReceiptLines); Qty. to Match for items that differ
#     item amounts (netAmount) -> each item's share of the charge
#     inner loop 2: quantityToAssign on this charge's rows for this
#                   receipt's items only (client's itemChargeAssignments)
#   GL variance lines (GLCODE) -> Account line + dimensions, as non-PO
# ---------------------------------------------------------------------------

def _seq(v):
    """Receipt line no as text: 10000, 10000.0, "10000" -> "10000"."""
    return str(int(float(v)))


def process_po_record(conn, dc: dict) -> dict:
    # dc        = one AP_DataConversions row (RECORD_ID, CLIENT_ID, COMPANY_ID, ...)
    # attempt   = this try's number (1, 2, 3...), from bc.InvoicePostLog
    # step(...) = writes one bc.InvoicePostLog row for this record and attempt
    record_id = dc["RECORD_ID"]
    attempt, step = start_attempt(conn, dc)

    try:
        # bc_guid = BC company id for COMPANY_ID 889 / 890
        # api     = standard BC API base for this company
        # custom  = client's custom API base for this company
        bc_guid = cfg.bc_company_guid(dc["COMPANY_ID"])
        api = f"{cfg.BC_API_BASE}/companies({bc_guid})"
        custom = f"{cfg.CUSTOM_API_BASE}/companies({bc_guid})"

        # header = the AP_DC_InvoiceHeader row (dict: column -> value)
        # lines  = the AP_DC_GL_Details rows, in SERIAL_NO order (list of dicts);
        #          l.get("COLUMN") reads one column of a line, None if empty
        header, lines = load_invoice(conn, dc)
        if header is None:
            raise Held(f"no AP_DC_InvoiceHeader row for RECORD_ID {record_id}")
        if not lines:
            raise Held("no AP_DC_GL_Details rows for this record")

        # receipt_lines  = GL rows with no GLCODE (items and charges)
        # variance_lines = GL rows with a GLCODE
        # grns           = the GRN_NUMBERs, in the order they first appear
        receipt_lines = [l for l in lines if not _text(l.get("GLCODE"))]
        variance_lines = [l for l in lines if _text(l.get("GLCODE"))]
        grns = list(dict.fromkeys(_text(l.get("GRN_NUMBER"))
                                  for l in receipt_lines))
        step("load", "ok",
             f"PO invoice, header ID {header.get('ID')}, GRN {grns}, "
             f"{len(receipt_lines)} receipt line(s), "
             f"{len(variance_lines)} GL variance line(s)")

        # ---- lookups, before anything is created in BC ------------------
        # prec_of = GRN -> its receipt number, e.g. {"PO-1001": "PREC-0176723"}
        # type_of = (GRN, receipt line no) -> BC line type ("Item", "Charge")
        prec_of, type_of = {}, {}
        cur = conn.cursor()
        if grns:
            cur.execute(
                f"""
                SELECT r.orderNumber, r.[number], rl.[sequence], rl.lineType
                FROM dbo.AP_DC_PurchaseReceipts r
                LEFT JOIN dbo.AP_DC_PurchaseReceiptLines rl
                  ON rl.documentId = r.id
                 AND rl.CLIENT_ID = r.CLIENT_ID AND rl.COMPANY_ID = r.COMPANY_ID
                WHERE r.CLIENT_ID = %s AND r.COMPANY_ID = %s
                  AND r.orderNumber IN ({", ".join("%s" for _ in grns)})
                """,
                (dc["CLIENT_ID"], dc["COMPANY_ID"], *grns))
            for grn, prec, seq, line_type in cur.fetchall():
                grn = str(grn).strip()
                prec_of[grn] = str(prec)
                if seq is not None:
                    type_of[(grn, _seq(seq))] = str(line_type or "")
            missing = [g for g in grns if g not in prec_of]
            if missing:
                raise Held(f"no purchase receipt for GRN {', '.join(missing)}")

        def is_charge(l):
            """True if this GL row is its receipt's Charge (Item) line."""
            key = (_text(l.get("GRN_NUMBER")), _seq(l.get("SEQUENCE")))
            return "CHARGE" in type_of.get(key, "").upper()

        # accounts = GL_Details ID -> BC account id, for each GL variance line
        accounts = {}
        for l in variance_lines:
            account_id, err = resolve_account(conn, dc["CLIENT_ID"],
                                              dc["COMPANY_ID"],
                                              l.get("GLCODE"), bc_guid)
            if err:
                raise Held(f"line SERIAL_NO {l.get('SERIAL_NO')}: {err}")
            accounts[l.get("ID")] = account_id

        # ---- header (resume if a previous attempt made one) -------------
        # invoice_id = BC id of the purchase invoice: the one an earlier attempt
        #              created (resume_invoice_id), or a new one created here
        invoice_id = resume_invoice_id(conn, record_id, api)
        if invoice_id:
            step("create_header", "skipped",
                 f"resuming invoice {invoice_id} from an earlier attempt",
                 inv_id=invoice_id)

            # a repost may come with a changed posting date
            if header.get("POSTING_DATE"):
                posting_date = str(header["POSTING_DATE"])[:10]
                bc_request("PATCH", f"{api}/purchaseInvoices({invoice_id})",
                           json_body={"postingDate": posting_date}, etag="*",
                           timeout=cfg.BC_HTTP_TIMEOUT)
                step("update_header", "ok", f"postingDate = {posting_date}",
                     inv_id=invoice_id)
                
        else:
            # body = the header fields sent to BC
            body = {"vendorNumber": str(header.get("VEND_CODE") or "").strip()}
            if header.get("INVOICE_NUMBER"):
                body["vendorInvoiceNumber"] = str(header["INVOICE_NUMBER"])
            if header.get("INVOICE_DATE"):
                body["invoiceDate"] = str(header["INVOICE_DATE"])[:10]
            if header.get("POSTING_DATE"):
                body["postingDate"] = str(header["POSTING_DATE"])[:10]
            if header.get("CURRENCY"):
                body["currencyCode"] = "USD"
            if not body["vendorNumber"]:
                raise Held("VEND_CODE is empty on AP_DC_InvoiceHeader")

            # created = BC's reply: the new invoice (id, number, ...)
            created = bc_request("POST", f"{api}/purchaseInvoices",
                                 json_body=body, timeout=cfg.BC_HTTP_TIMEOUT)
            invoice_id = created["id"]
            step("create_header", "ok", str(body),
                 inv_id=invoice_id, inv_no=created.get("number"))
            link_invoice_status(conn, bc_guid, created, record_id)

        # pinv = the invoice's PINV number (item charge rows are found by it)
        pinv = (bc_get(f"{api}/purchaseInvoices({invoice_id})",
                       timeout=cfg.BC_HTTP_TIMEOUT) or {}).get("number")

        # line_of = GL_Details ID -> BC line id, for lines an earlier attempt
        #           already created (step line_<ID>, Detail starts with the BC
        #           line id), so a retry never adds a line twice
        cur.execute("SELECT Step, Detail FROM bc.InvoicePostLog "
                    "WHERE RecordId = %s AND BcInvoiceId = %s AND Outcome = 'ok'",
                    (record_id, invoice_id))
        line_of = {r[0][5:]: str(r[1]).split(" ")[0] for r in cur.fetchall()
                   if str(r[0]).startswith("line_")}

        # lines_url = this invoice's lines in BC
        # known     = BC line id -> the line, for the lines on the invoice; a
        #             line id not in here after getReceiptLines is the new line
        lines_url = f"{api}/purchaseInvoices({invoice_id})/purchaseInvoiceLines"
        known = {x["id"]: x for x in (bc_get(
            lines_url, timeout=cfg.BC_HTTP_TIMEOUT) or {}).get("value", [])}

        # ---- receipt lines, GRN by GRN ----------------------------------
        for grn in grns:
            receipt_no = prec_of[grn]
            group = [l for l in receipt_lines if _text(l.get("GRN_NUMBER")) == grn]
            group.sort(key=lambda l: not is_charge(l))   # charge line first

            # inner loop 1: add the lines; remember the charge and item lines
            # charge_line_id = this receipt's charge line on the invoice
            # item_line_ids  = this receipt's item lines on the invoice
            charge_line_id, item_line_ids = None, []
            for l in group:
                line_id = line_of.get(str(l.get("ID")))
                if not line_id:
                    # line_no = the receipt line no, from SEQUENCE ("10000")
                    line_no = _seq(l.get("SEQUENCE"))
                    bc_request("POST", f"{custom}/receiptInvoices({invoice_id})"
                               f"/Microsoft.NAV.getReceiptLines",
                               json_body={"receiptLineNos": line_no,
                                          "receiptNo": receipt_no},
                               timeout=cfg.BC_HTTP_TIMEOUT)
                    # the new line = the one not there before (BC also adds a
                    # "Receipt No. ...:" comment line - ignored)
                    after = (bc_get(lines_url, timeout=cfg.BC_HTTP_TIMEOUT)
                             or {}).get("value", [])
                    new = [x["id"] for x in after if x["id"] not in known
                           and x.get("lineType") != "Comment"]
                    known = {x["id"]: x for x in after}
                    if not new:
                        raise Held(f"getReceiptLines {receipt_no} line {line_no} "
                                   f"added no line for SERIAL_NO "
                                   f"{l.get('SERIAL_NO')}")
                    line_id = new[0]
                    step(f"line_{l.get('ID')}", "ok",
                         f"{line_id} {receipt_no} line {line_no}"
                         + (" charge" if is_charge(l) else ""), inv_id=invoice_id)

                if is_charge(l):
                    charge_line_id = line_id
                    continue
                item_line_ids.append(line_id)

                # Qty. to Match = QUANTITY, only when it differs from the line
                # qty = GL_Details QUANTITY; got = quantity on the BC line
                if l.get("QUANTITY") is not None:
                    qty = float(l["QUANTITY"])
                    got = known.get(line_id, {}).get("quantity")
                    if got is None or round(float(got), 5) != round(qty, 5):
                        bc_request("PATCH",
                                   f"{custom}/purchaseLineMatches({line_id})",
                                   json_body={"dcgcQtyToMatch": qty}, etag="*",
                                   timeout=cfg.BC_HTTP_TIMEOUT)
                        step(f"qty_{l.get('ID')}", "ok",
                             f"dcgcQtyToMatch = {qty} (BC line had {got})",
                             inv_id=invoice_id)

            if not charge_line_id:
                continue                         # no charge on this receipt

            # now      = the invoice's lines after the qty patches
            # charge_no = the charge line's Line No. on the invoice
            # amount    = item Line No. -> its netAmount
            now = {x["id"]: x for x in (bc_get(
                lines_url, timeout=cfg.BC_HTTP_TIMEOUT) or {}).get("value", [])}
            known = now
            charge_no = int(now[charge_line_id]["sequence"])
            amount = {int(now[i]["sequence"]): float(now[i].get("netAmount") or 0)
                      for i in item_line_ids}
            total = sum(amount.values())
            if total <= 0:
                raise Held(f"GRN {grn}: item total is 0, nothing to assign "
                           f"the charge to")

            # share = item amount / items total (charge quantity is 1);
            # the last item takes the rounding remainder, so they add up to 1
            share = {}
            nos = list(amount)
            for no in nos[:-1]:
                share[no] = round(amount[no] / total, 5)
            share[nos[-1]] = round(1 - sum(share.values()), 5)

            # inner loop 2: this charge's rows for this receipt's items only
            rows = (bc_get(f"{custom}/itemChargeAssignments"
                           f"?$filter=documentNo eq '{pinv}'",
                           timeout=cfg.BC_HTTP_TIMEOUT) or {}).get("value", [])
            for row in rows:
                if int(row["documentLineNo"]) != charge_no:
                    continue                     # another receipt's charge
                if int(row["appliesToDocLineNo"]) not in share:
                    continue                     # another receipt's item
                bc_request("PATCH", f"{custom}/itemChargeAssignments({row['id']})",
                           json_body={"quantityToAssign":
                                      share[int(row["appliesToDocLineNo"])]},
                           etag="*", timeout=cfg.BC_HTTP_TIMEOUT)
            step(f"assign_{grn}", "ok",
                 f"charge line {charge_no}, total {total}: {share}",
                 inv_id=invoice_id)

        # ---- GL variance lines: Account line + dimensions ---------------
        for l in variance_lines:
            if str(l.get("ID")) in line_of:
                continue                         # made by an earlier attempt
            # new_line = BC's reply, with the new line's id
            new_line = bc_request("POST", lines_url, json_body={
                "lineType": "Account",
                "accountId": accounts[l.get("ID")],
                "description": str(_text(l.get("DESCRIPTION"))
                                   or l.get("GL_DESCR") or "")[:100],
                "quantity": 1,
                "unitCost": float(l.get("AMOUNT") or 0),
            }, timeout=cfg.BC_HTTP_TIMEOUT)
            step(f"line_{l.get('ID')}", "ok", f"{new_line['id']} GL "
                 f"{l.get('GLCODE')} amount {l.get('AMOUNT')}", inv_id=invoice_id)
            post_dimensions(api, invoice_id, new_line["id"], l, step)

        # ---- posting description (client's custom API) ------------------
        post_desc = str(header["DESCRIPTION"])
        body = {cfg.POSTING_DESC_FIELD: post_desc,
                **header_references(post_desc, is_po=True)}
        bc_request("PATCH", f"{custom}/{cfg.CUSTOM_INVOICE_ENTITY}({invoice_id})",
                   json_body=body,
                   etag="*", timeout=cfg.BC_HTTP_TIMEOUT)
        step("posting_description", "ok", str(body))

        # ---- invoice PDF ------------------------------------------------
        attach_invoice_pdf(bc_guid, invoice_id, record_id, step)

        # invoice = the BC invoice as it is now; number = its PINV number
        invoice = bc_get(f"{api}/purchaseInvoices({invoice_id})",
                         timeout=cfg.BC_HTTP_TIMEOUT) or {}
        number = invoice.get("number")

        # ---- post, or leave as a draft ----------------------------------
        # outcome = "posted" or "draft_created", returned in the result
        # if cfg.POST_MODE == "post":
        if cfg.POST_MODE == "post":
            bc_request("POST", f"{api}/purchaseInvoices({invoice_id})"
                       f"/Microsoft.NAV.post", timeout=cfg.BC_HTTP_TIMEOUT)
            step("post_invoice", "ok", number, inv_id=invoice_id, inv_no=number)
            outcome = "posted"
        else:
            step("post_invoice", "skipped",
                 "AP_POST_MODE=draft - a BC user reviews and posts",
                 inv_id=invoice_id, inv_no=number)
            outcome = "draft_created"

        # ERP_POST -> 'P' and the CF audit row
        mark_posted(conn, record_id, number or invoice_id)
        step("erp_post", "ok", f"ERP_POST set to {cfg.DC_ERP_POST_DONE}")

        return {"recordId": record_id, "invoiceType": "PO",
                "status": outcome, "invoiceId": invoice_id,
                "invoiceNumber": number, "lines": len(lines),
                "totalAmountExcludingTax":
                    invoice.get("totalAmountExcludingTax")}

    except Exception as e:
        # any failure: log it, ERP_ERROR, ERP_POST 'N' (or 'E' after the last
        # retry), CF audit row
        return mark_failed(conn, record_id, attempt, e, step)


# ---------------------------------------------------------------------------
# Batch
# ---------------------------------------------------------------------------

def run_batch(conn, limit=None, record_id=None) -> dict:
    """
    record_id given -> just that one, ignoring STATUS/ERP_POST, for UAT.
    Otherwise everything pending (PO and non-PO), up to the batch size.
    """
    if record_id is not None:
        cur = conn.cursor()
        cur.execute(
            f"""
            SELECT dc.RECORD_ID, dc.CLIENT_ID, dc.COMPANY_ID, dc.DOC_NO,
                   dc.INVOICE_TYPE, dc.STATUS, dc.ERP_POST
            FROM dbo.AP_DataConversions dc
            WHERE dc.RECORD_ID = %s AND {cfg.company_scope_sql('dc')}
            """,
            (record_id,),
        )
        records = _rows(cur)
        if not records:
            return {"picked": 0,
                    "note": f"RECORD_ID {record_id} not found within "
                            f"CLIENT_ID {cfg.CLIENT_ID} / companies "
                            f"{cfg.COMPANY_IDS}",
                    "results": []}
    else:
        records = pending_records(conn, limit)

    results = []
    for dc in records:
        # One record's failure never stops the others.
        try:
            if dc.get("ERP_POST") == 'D': 
                cfg.POST_MODE = "draft"
            else:
                cfg.POST_MODE = "post"
                #cfg.POST_MODE = "draft"
            if str(dc.get("INVOICE_TYPE") or "").strip().upper() == "PO":
                results.append(process_po_record(conn, dc))
            else:
                results.append(process_record(conn, dc))
        except Exception as e:
            log.exception("Record %s failed outside its own error handling",
                          dc.get("RECORD_ID"))
            try:
                conn.rollback()
            except Exception:
                pass
            results.append({"recordId": dc.get("RECORD_ID"),
                            "status": "error", "error": str(e)[:500]})

    return {"picked": len(records), "mode": cfg.POST_MODE, "results": results}
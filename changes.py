    record = bc_get(f"{BC_API_BASE}/{resource.lstrip('/')}", allow_404=True,
                    timeout=BC_HTTP_TIMEOUT)
    if record is None:
        # Gone from BC before this event was processed (e.g. a draft deleted
        # right after it was created). Its 'deleted' event removes our row.
        logging.info("%s %s no longer in BC - %s event skipped",
                     entity, record_id, change_type)
        return
    upsert_stg(conn, entity, record, company_id, company_name)


TRANSIENT_ERRORS = ("deadlock", "jit load", "changed in the database",
                    "just updated this page")

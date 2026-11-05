# -*- coding: utf-8 -*-
"""
Desktop compatibility API for WMS stock balance pull + location breakdown.

The Printechs WMS desktop app calls printechs_wms.api.stock_balance.* — this module
forwards to the canonical implementations in wms_stock_drilldown / cycle_count_batch.
"""
from __future__ import annotations

import frappe
from frappe import _
from frappe.utils import cint, cstr, flt

DESKTOP_STOCK_SYNC_PAGE_SIZE = 5000


@frappe.whitelist()
def get_item_location_carton_balance(item_code=None, warehouse=None, company=None, limit=500, include_zero=0):
    """
    Location breakdown for desktop Item screen (Show Location Breakdown).
    Maps drilldown rows to desktop column names.
    """
    from printechs_wms.api.stock_balance_indexes import normalize_stock_balance_warehouse
    from printechs_wms.api.wms_stock_drilldown import get_item_location_carton_balance as _fetch

    warehouse = normalize_stock_balance_warehouse(warehouse)
    resp = _fetch(
        item_code=item_code,
        warehouse=warehouse,
        company=company,
        limit=cint(limit) or 2000,
    )
    if not resp.get("ok"):
        return resp

    include_zero = cint(include_zero or 0)
    rows = []
    for r in resp.get("rows") or []:
        balance = flt(r.get("balance"))
        if not include_zero and balance == 0:
            continue
        rows.append(
            {
                "location_id": r.get("location"),
                "carton_id": (r.get("carton") or "").strip(),
                "warehouse": r.get("warehouse"),
                "in_qty": 0,
                "out_qty": 0,
                "balance_qty": balance,
                "reserved_qty": flt(r.get("reserved")),
                "available_qty": flt(r.get("available")),
                "last_txn_datetime": r.get("last_txn_datetime"),
            }
        )

    total = sum(flt(x.get("balance_qty")) for x in rows)
    return {
        "ok": True,
        "item_code": (item_code or "").strip(),
        "warehouse": warehouse,
        "company": company,
        "rows": rows,
        "count": len(rows),
        "total_balance_qty": total,
    }


@frappe.whitelist()
def pull_stock_balances_for_wms(
    company=None,
    warehouse=None,
    item_code=None,
    last_txn_after=None,
    include_zero=0,
    limit=None,
    offset=0,
):
    """
    Incremental stock pull for desktop Sync (after cycle count post or periodically).
    """
    from printechs_wms.api.cycle_count_batch import get_stock_balance_compact

    page_limit = cint(limit) or DESKTOP_STOCK_SYNC_PAGE_SIZE
    return get_stock_balance_compact(
        company=company,
        warehouse=warehouse,
        item_code=item_code,
        last_txn_after=last_txn_after,
        include_zero=include_zero,
        limit=page_limit,
        offset=offset,
    )


@frappe.whitelist()
def get_stock_balance_compact(
    company=None,
    warehouse=None,
    item_code=None,
    last_txn_after=None,
    include_zero=0,
    limit=None,
    offset=0,
):
    """Alias used by some desktop builds."""
    return pull_stock_balances_for_wms(
        company=company,
        warehouse=warehouse,
        item_code=item_code,
        last_txn_after=last_txn_after,
        include_zero=include_zero,
        limit=limit,
        offset=offset,
    )


@frappe.whitelist()
def get_item_stock_totals(item_code=None, warehouse=None, company=None, include_zero=0):
    """Item-level total + breakdown for desktop."""
    from printechs_wms.api.cycle_count_batch import get_item_wms_stock_for_desktop

    return get_item_wms_stock_for_desktop(
        item_code=item_code,
        warehouse=warehouse,
        company=company,
        include_zero=include_zero,
    )


def _parse_release_cartons(release_cartons):
    import json

    if not release_cartons:
        return []
    if isinstance(release_cartons, str):
        release_cartons = release_cartons.strip()
        if not release_cartons:
            return []
        try:
            release_cartons = json.loads(release_cartons)
        except Exception:
            return []
    if isinstance(release_cartons, dict):
        return [release_cartons]
    return release_cartons if isinstance(release_cartons, list) else []


def _apply_release_cartons(release_cartons, *, company, warehouse) -> list[dict]:
    from printechs_wms.api.stock_balance_desktop import release_wms_reserved_for_row

    released = []
    for row in _parse_release_cartons(release_cartons):
        if not isinstance(row, dict):
            continue
        item_code = (row.get("item_code") or "").strip()
        location_id = (row.get("location_id") or row.get("bin_location") or row.get("location") or "").strip()
        carton_id = (row.get("carton_id") or row.get("carton") or "").strip()
        wh = row.get("warehouse") or warehouse
        co = row.get("company") or company
        if not item_code and not row.get("name"):
            continue
        result = release_wms_reserved_for_row(
            name=(row.get("name") or "").strip() or None,
            item_code=item_code,
            warehouse=wh,
            company=co,
            location_id=location_id,
            carton_id=carton_id,
        )
        result["item_code"] = item_code
        result["carton_id"] = carton_id
        result["location_id"] = location_id
        released.append(result)
    if released:
        frappe.db.commit()
    return released


@frappe.whitelist(methods=["POST", "GET"])
def refresh_item_stock_for_desktop(
    item_code=None,
    warehouse=None,
    company=None,
    include_zero=0,
    release_cartons=None,
):
    """
    Posted floor qty for one item from ERP ``WMS Stock Balance`` (desktop Refresh).

    ``reserved_qty`` is echoed from ERP WMS rows only — not ERP Bin. WMS should
    replace local **qty** on apply and keep local pick reserved until PUT/writeback.

    On **carton close**, pass ``release_cartons`` (JSON list) to zero ERP reserved
    before returning rows — refresh alone does not clear reserved.
    """
    from printechs_wms.api.stock_balance_desktop import desktop_refresh_payload
    from printechs_wms.api.stock_balance_indexes import normalize_stock_balance_warehouse

    item_code = (item_code or "").strip()
    if not item_code:
        frappe.throw(_("item_code is required"))

    warehouse = normalize_stock_balance_warehouse(warehouse)
    company = (company or frappe.defaults.get_user_default("Company") or "").strip() or None

    released = _apply_release_cartons(release_cartons, company=company, warehouse=warehouse)

    base = get_item_stock_totals(
        item_code=item_code,
        warehouse=warehouse,
        company=company,
        include_zero=include_zero,
    )
    payload = desktop_refresh_payload(
        item_code=item_code,
        company=company,
        warehouse=warehouse,
        raw_rows=_raw_balance_rows_from_desktop_breakdown(base),
        source="erp_live",
        cleared_cartons=[],
    )
    if released:
        payload["released_cartons"] = released
    return payload


def _raw_balance_rows_from_desktop_breakdown(base: dict) -> list[dict]:
    """Rebuild minimal DB-shaped rows from get_item_wms_stock_for_desktop output."""
    out = []
    for r in base.get("rows") or []:
        out.append(
            {
                "name": r.get("name"),
                "item_code": r.get("item_code") or base.get("item_code"),
                "company": r.get("company") or base.get("company"),
                "warehouse": r.get("warehouse") or base.get("warehouse"),
                "location": r.get("location") or r.get("location_id"),
                "carton": r.get("carton_id") or r.get("carton"),
                "qty": r.get("qty") if r.get("qty") is not None else r.get("balance_qty"),
                "reserved_qty": r.get("reserved_qty"),
                "last_txn_datetime": r.get("last_txn_datetime"),
            }
        )
    return out


@frappe.whitelist(methods=["POST", "GET"])
def refresh_item_location_breakdown(
    item_code=None,
    warehouse=None,
    company=None,
    include_zero=0,
    release_cartons=None,
):
    """Alias for desktop Refresh button."""
    return refresh_item_stock_for_desktop(
        item_code=item_code,
        warehouse=warehouse,
        company=company,
        include_zero=include_zero,
        release_cartons=release_cartons,
    )


@frappe.whitelist(methods=["POST", "GET"])
def sync_item_stock_balances(item_code=None, warehouse=None, company=None, include_zero=0):
    """Fallback desktop refresh — same row shape as refresh_item_stock_for_desktop."""
    from printechs_wms.api.stock_balance_desktop import desktop_refresh_payload
    from printechs_wms.api.stock_balance_indexes import normalize_stock_balance_warehouse

    item_code = (item_code or "").strip()
    if not item_code:
        frappe.throw(_("item_code is required"))

    warehouse = normalize_stock_balance_warehouse(warehouse)
    company = (company or frappe.defaults.get_user_default("Company") or "").strip() or None

    result = pull_stock_balances_for_wms(
        company=company,
        warehouse=warehouse,
        item_code=item_code,
        include_zero=include_zero,
        limit=10000,
        offset=0,
    )
    return desktop_refresh_payload(
        item_code=item_code,
        company=company,
        warehouse=warehouse,
        raw_rows=result.get("rows") or [],
        source="erp_live",
        cleared_cartons=[],
    )


@frappe.whitelist(methods=["POST"])
def release_wms_reserved_on_carton_close(
    name=None,
    item_code=None,
    warehouse=None,
    company=None,
    location_id=None,
    carton_id=None,
    refresh_item=1,
    include_zero=0,
):
    """
    Zero ``reserved_qty`` when a pick/source carton is closed, then optionally refresh item stock.

    Desktop/WMS should call this on carton close (or pass ``release_cartons`` on refresh).
    """
    from printechs_wms.api.stock_balance_desktop import release_wms_reserved_for_row
    from printechs_wms.api.stock_balance_indexes import normalize_stock_balance_warehouse

    warehouse = normalize_stock_balance_warehouse(warehouse)
    company = (company or frappe.defaults.get_user_default("Company") or "").strip() or None
    item_code = (item_code or "").strip()

    released = release_wms_reserved_for_row(
        name=(name or "").strip() or None,
        item_code=item_code,
        warehouse=warehouse,
        company=company,
        location_id=location_id,
        carton_id=carton_id,
    )
    if not released.get("ok"):
        frappe.throw(_("WMS Stock Balance row not found for this item/location/carton"))

    frappe.db.commit()

    out = {"ok": True, "released": released}
    if cint(refresh_item) and item_code:
        out["refresh"] = refresh_item_stock_for_desktop(
            item_code=item_code,
            warehouse=warehouse,
            company=company,
            include_zero=include_zero,
        )
    return out


@frappe.whitelist(methods=["POST"])
def update_wms_reserved_qty(
    name=None,
    reserved_qty=None,
    item_code=None,
    warehouse=None,
    location_id=None,
    carton_id=None,
    company=None,
):
    """
    Update ``WMS Stock Balance.reserved_qty`` after a pick (alternative to REST PUT).

    Prefer ``name`` from GET WMS Stock Balance. Or match item + warehouse + location + carton.
    Does not change ``qty``.
    """
    from printechs_wms.api.stock_balance_desktop import find_wms_balance_name
    from printechs_wms.api.stock_balance_indexes import normalize_stock_balance_warehouse

    reserved_qty = flt(reserved_qty)
    doc_name = (name or "").strip()

    if not doc_name:
        item_code = (item_code or "").strip()
        if not item_code:
            frappe.throw(_("name or item_code is required"))
        warehouse = normalize_stock_balance_warehouse(warehouse)
        company = (company or frappe.defaults.get_user_default("Company") or "").strip()
        if not warehouse or not (location_id or "").strip():
            frappe.throw(_("warehouse and location_id are required when name is omitted"))
        doc_name = find_wms_balance_name(
            item_code=item_code,
            warehouse=warehouse,
            company=company,
            location_id=location_id,
            carton_id=carton_id,
        )
        if not doc_name:
            frappe.throw(_("WMS Stock Balance row not found for this item/location/carton"))

    frappe.db.set_value(
        "WMS Stock Balance",
        doc_name,
        "reserved_qty",
        reserved_qty,
        update_modified=True,
    )
    frappe.db.commit()

    row = frappe.get_doc("WMS Stock Balance", doc_name).as_dict()
    return {
        "ok": True,
        "data": {
            "name": row.get("name"),
            "item_code": row.get("item_code"),
            "warehouse": row.get("warehouse"),
            "location": row.get("location"),
            "bin_location": row.get("bin_location"),
            "carton": row.get("carton"),
            "carton_id": row.get("carton_id"),
            "qty": flt(row.get("qty")),
            "reserved_qty": flt(row.get("reserved_qty")),
        },
    }


@frappe.whitelist(methods=["POST"])
def bulk_update_wms_reserved_qty(updates=None):
    """
    Desktop: push pick reserved for multiple cartons after GET ``name`` keys.

    ``updates``: JSON list of ``{name, reserved_qty}`` or form field ``updates``.
    """
    import json

    if isinstance(updates, str):
        updates = json.loads(updates) if updates.strip().startswith("[") else None
    if not isinstance(updates, list):
        raw = frappe.form_dict.get("updates")
        if isinstance(raw, str):
            updates = json.loads(raw)
        elif isinstance(raw, list):
            updates = raw
        else:
            updates = []

    if not updates:
        frappe.throw(_("updates list is required"))

    results = []
    for row in updates:
        if not isinstance(row, dict):
            continue
        name = (row.get("name") or "").strip()
        if not name:
            continue
        rq = flt(row.get("reserved_qty"))
        if not frappe.db.exists("WMS Stock Balance", name):
            results.append({"name": name, "ok": False, "error": "not_found"})
            continue
        frappe.db.set_value("WMS Stock Balance", name, "reserved_qty", rq, update_modified=True)
        results.append({"name": name, "ok": True, "reserved_qty": rq})

    frappe.db.commit()
    return {"ok": True, "count": len(results), "results": results}


@frappe.whitelist(methods=["POST"])
def apply_wms_stock_moves(
    payload=None,
    moves=None,
    company=None,
    warehouse=None,
    stock_entry=None,
    voucher_name=None,
    in_transit_stock_entry=None,
    transfer_in_id=None,
    receipt_stock_entry=None,
):
    """
    Manual WMS floor post (bin + carton on WMS Stock Balance).

    Transfer-in: use ``end_transit_create_receipt`` (Push to ERP) — it posts the ERP receipt and
    applies WMS floor in one call; bin/carton are not sent to ERP Stock Entry.

    Retry / other flows: ``moves`` / ``items`` with item_code, qty, location_id, carton_id;
    ``company``, ``warehouse``; ``receipt_stock_entry`` or ``in_transit_stock_entry``.
    """
    from printechs_wms.api.stock_balance_apply_moves import apply_wms_stock_moves_payload
    from printechs_wms.api.wms_api_auth import ensure_wms_pull_api_access

    ensure_wms_pull_api_access()

    data = {}
    if isinstance(payload, dict):
        data.update(payload)
    elif isinstance(payload, str) and payload.strip():
        import json

        try:
            data.update(json.loads(payload))
        except Exception:
            pass
    # Merge remaining form fields (desktop may send STE refs outside ``payload`` JSON).
    for key, val in (frappe.form_dict or {}).items():
        if key in ("cmd", "data", "payload") or val in (None, ""):
            continue
        if key not in data or not cstr(data.get(key)).strip():
            data[key] = val
    if moves is not None:
        data["moves"] = moves
    if company:
        data["company"] = company
    if warehouse:
        data["warehouse"] = warehouse
    if stock_entry:
        data["stock_entry"] = stock_entry
    if voucher_name:
        data["voucher_name"] = voucher_name
    if in_transit_stock_entry:
        data["in_transit_stock_entry"] = in_transit_stock_entry
    if transfer_in_id:
        data["transfer_in_id"] = transfer_in_id
    if receipt_stock_entry:
        data["receipt_stock_entry"] = receipt_stock_entry

    if isinstance(data.get("kwargs"), dict):
        nested = data.pop("kwargs")
        for key, val in nested.items():
            if key not in data or data.get(key) in (None, "", []):
                data[key] = val

    result = apply_wms_stock_moves_payload(data)
    frappe.db.commit()
    return result


@frappe.whitelist(allow_guest=True, methods=["POST", "GET"])
def pull_stock_for_transaction(company=None, doctype=None, name=None, replace=1):
    """
    Return WMS balance rows touched by one submitted/cancelled STE, PR, or SR.
    WMS API calls this in the background after the ERP document name exists.

    Auth: Frappe ``Authorization: token <api_key>:<secret>`` (recommended), or Guest with
    ``X-WMS-Integration-Key`` when WMS Inbound API Key is set in WMS Integration Settings.
    """
    from printechs_wms.api.wms_api_auth import ensure_wms_pull_api_access
    from printechs_wms.api.stock_balance_transaction_pull import pull_stock_for_transaction_payload

    ensure_wms_pull_api_access()

    return pull_stock_for_transaction_payload(
        {
            "company": company,
            "doctype": doctype,
            "name": name,
            "replace": replace,
        }
    )


@frappe.whitelist(methods=["POST", "GET"])
def pull_stock_transactions_for_wms(
    company=None,
    from_date=None,
    to_date=None,
    doctypes=None,
    known_names=None,
    include_cancelled=1,
    include_submitted=1,
    replace=1,
    page_size=200,
    start=0,
):
    """
    Batch transaction pull for Desktop schedule / Pull from ERPNext.
    """
    from printechs_wms.api.stock_balance_transaction_pull import pull_stock_transactions_for_wms_payload

    return pull_stock_transactions_for_wms_payload(
        {
            "company": company,
            "from_date": from_date,
            "to_date": to_date,
            "doctypes": doctypes,
            "known_names": known_names,
            "include_cancelled": include_cancelled,
            "include_submitted": include_submitted,
            "replace": replace,
            "page_size": page_size,
            "start": start,
        }
    )


@frappe.whitelist()
def get_wms_erp_stock_variance(
    company=None,
    warehouse=None,
    item_code=None,
    only_mismatch=1,
    min_variance=0.0001,
    limit=500,
):
    """List items where sum(WMS Stock Balance) != ERP Bin qty."""
    from printechs_wms.api.wms_erp_stock_variance import get_wms_erp_stock_variance as _fn

    return _fn(
        company=company,
        warehouse=warehouse,
        item_code=item_code,
        only_mismatch=only_mismatch,
        min_variance=min_variance,
        limit=limit,
    )


@frappe.whitelist()
def get_item_wms_erp_variance(item_code=None, warehouse=None, company=None):
    """Single-item WMS vs ERP check with bin/carton lines."""
    from printechs_wms.api.wms_erp_stock_variance import get_item_wms_erp_variance as _fn

    return _fn(item_code=item_code, warehouse=warehouse, company=company)

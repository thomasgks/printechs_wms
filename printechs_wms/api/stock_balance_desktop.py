# -*- coding: utf-8 -*-
"""Row shape for WMS desktop Refresh / location breakdown (ERP WMS Stock Balance)."""

from __future__ import annotations

import frappe
from frappe.utils import cstr, flt

BALANCE_DT = "WMS Stock Balance"


def resolve_location_link(location_id: str | None) -> str:
    loc = cstr(location_id).strip()
    if not loc:
        return ""
    if frappe.db.exists("WMS Bin Location", loc):
        return loc
    return frappe.db.get_value("WMS Bin Location", {"location_id": loc}, "name") or loc


def find_wms_balance_name(
    *,
    item_code: str,
    warehouse: str,
    location_id: str,
    carton_id: str = "",
    company: str | None = None,
    name: str | None = None,
) -> str | None:
    if name and frappe.db.exists(BALANCE_DT, name):
        return name
    loc_link = resolve_location_link(location_id)
    if not item_code or not warehouse or not loc_link:
        return None
    filters = {
        "item_code": item_code.strip(),
        "warehouse": warehouse,
        "location": loc_link,
        "carton": cstr(carton_id).strip(),
    }
    if company:
        filters["company"] = company
    return frappe.db.get_value(BALANCE_DT, filters, "name")


def release_wms_reserved_for_row(*, name: str | None = None, **match_kwargs) -> dict:
    """Set ``reserved_qty`` to 0 for one balance row."""
    doc_name = find_wms_balance_name(name=name, **match_kwargs) if not name else name
    if not doc_name:
        return {"ok": False, "error": "not_found"}
    prev = flt(frappe.db.get_value(BALANCE_DT, doc_name, "reserved_qty"))
    if prev == 0:
        return {"ok": True, "name": doc_name, "reserved_qty": 0.0, "changed": False}
    frappe.db.set_value(BALANCE_DT, doc_name, "reserved_qty", 0, update_modified=True)
    return {"ok": True, "name": doc_name, "reserved_qty": 0.0, "changed": True, "previous_reserved_qty": prev}


def location_id_for_desktop(location_link: str | None) -> str:
    """Resolve WMS Bin Location link → Location ID string for mobile/desktop."""
    loc = cstr(location_link).strip()
    if not loc:
        return ""
    if frappe.db.exists("WMS Bin Location", loc):
        lid = frappe.db.get_value("WMS Bin Location", loc, "location_id")
        return cstr(lid).strip() or loc
    return loc


def desktop_row_from_wms_balance(row: dict) -> dict:
    """One WMS Stock Balance row → desktop refresh / breakdown payload."""
    loc_id = location_id_for_desktop(row.get("location"))
    carton = cstr(row.get("carton")).strip()
    qty = flt(row.get("qty"))
    reserved = flt(row.get("reserved_qty"))
    return {
        "name": row.get("name"),
        "item_code": row.get("item_code"),
        "company": row.get("company"),
        "warehouse": row.get("warehouse"),
        "location_id": loc_id,
        "location": row.get("location"),
        "bin_location": loc_id,
        "carton_id": carton,
        "carton": carton,
        "in_qty": 0,
        "out_qty": 0,
        "balance_qty": qty,
        "qty": qty,
        "reserved_qty": reserved,
        "available_qty": qty - reserved,
        "last_txn_datetime": row.get("last_txn_datetime"),
    }


def desktop_refresh_payload(
    *,
    item_code: str,
    company: str | None,
    warehouse: str | None,
    raw_rows: list[dict],
    source: str = "erp_live",
    cleared_cartons: list | None = None,
) -> dict:
    rows = [desktop_row_from_wms_balance(r) for r in raw_rows]
    total = sum(flt(x.get("balance_qty")) for x in rows)
    return {
        "ok": True,
        "item_code": item_code,
        "company": company,
        "warehouse": warehouse,
        "total_balance_qty": total,
        "count": len(rows),
        "source": source,
        "replace_local_cache": True,
        "cleared_cartons": cleared_cartons or [],
        "rows": rows,
        "balances": rows,
        "location_breakdown": rows,
        "carton_stock": rows,
        # WMS apply hints (qty replace; reserved is echo-only on refresh)
        "apply_qty_with_replace": True,
        "reserved_qty_on_refresh": "echo_from_erp_wms_stock_balance",
        "wms_should_preserve_local_reserved_on_qty_apply": True,
        "clear_erp_reserved_on_carton_close": "use release_cartons or release_wms_reserved_on_carton_close",
        "erp_bin_reserved_not_used": True,
    }

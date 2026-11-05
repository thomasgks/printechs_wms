# -*- coding: utf-8 -*-
"""Keep WMS floor totals in line with ERP Bin after stock movements."""

from __future__ import annotations

import frappe
from frappe import _
from frappe.utils import cint, cstr, flt

from printechs_wms.api.stock_balance_indexes import normalize_stock_balance_warehouse
from printechs_wms.api.wms_erp_stock_variance import _variance_rows
from printechs_wms.api.wms_stock_movement import (
    align_wms_floor_to_erp_for_item,
    get_erp_bin_qty,
    get_wms_warehouse_total,
)


def is_main_wms_warehouse(warehouse: str | None) -> bool:
    return cstr(warehouse).strip().lower().startswith("main warehouse")


def trim_wms_floor_if_above_erp(company: str, warehouse: str, item_code: str) -> dict | None:
    """Reduce WMS when floor total exceeds ERP Bin; no-op when already aligned or WMS is low."""
    if not (company and warehouse and item_code):
        return None
    wms = get_wms_warehouse_total(company, warehouse, item_code)
    erp = get_erp_bin_qty(item_code, warehouse)
    if wms <= erp + 1e-9:
        return None
    return align_wms_floor_to_erp_for_item(company, warehouse, item_code, dry_run=False)


def on_stock_entry_submit_trim_wms_floor(doc, method=None):
    """
    After ERP Bin updates on submit, trim WMS floor on source warehouses (Main) when it exceeds Bin.

    ERP Stock Entries often post without a matching WMS pick line; this prevents carton drift.
    """
    if not doc or doc.doctype != "Stock Entry" or int(doc.docstatus or 0) != 1:
        return

    company = cstr(doc.company).strip()
    if not company:
        return

    pairs: set[tuple[str, str]] = set()
    for row in doc.items or []:
        wh = cstr(row.s_warehouse or "").strip()
        item_code = cstr(row.item_code or "").strip()
        if wh and item_code and is_main_wms_warehouse(wh):
            pairs.add((wh, item_code))

    for wh, item_code in pairs:
        try:
            trim_wms_floor_if_above_erp(company, wh, item_code)
        except Exception:
            frappe.log_error(
                title=_("WMS floor trim failed on Stock Entry {0}").format(doc.name),
                message=frappe.get_traceback(),
            )


def align_wms_floor_to_erp_batch(
    *,
    company: str,
    warehouse: str | None = None,
    item_codes: list[str] | None = None,
    min_excess: float = 0.0001,
    limit: int = 500,
    dry_run: bool = True,
) -> dict:
    """Align many items where WMS floor total exceeds ERP Bin (WMS high only)."""
    company = cstr(company).strip()
    if not company:
        frappe.throw(_("company is required"))

    warehouse = normalize_stock_balance_warehouse(warehouse) if warehouse else None
    limit = max(1, min(cint(limit) or 500, 5000))
    min_excess = abs(flt(min_excess))
    codes = [cstr(c).strip() for c in (item_codes or []) if cstr(c).strip()]

    if codes:
        results = []
        for item_code in codes[:limit]:
            wh = warehouse
            if not wh:
                wh = frappe.db.get_value(
                    "WMS Stock Balance",
                    {"company": company, "item_code": item_code},
                    "warehouse",
                )
            if not wh:
                results.append({"item_code": item_code, "skipped": True, "reason": "no_warehouse"})
                continue
            if dry_run:
                results.append(
                    align_wms_floor_to_erp_for_item(company, wh, item_code, dry_run=True)
                )
            else:
                r = align_wms_floor_to_erp_for_item(company, wh, item_code, dry_run=False)
                results.append(r)
        aligned = sum(1 for r in results if r.get("ok") and not r.get("dry_run"))
        return {
            "ok": True,
            "dry_run": dry_run,
            "company": company,
            "warehouse": warehouse,
            "item_codes": codes,
            "results": results,
            "aligned_count": aligned,
        }

    rows = _variance_rows(
        company=company,
        warehouse=warehouse,
        item_code=None,
        only_mismatch=1,
        min_variance=min_excess,
        limit=limit * 3,
    )
    candidates = [r for r in rows if flt(r.get("variance")) > min_excess][:limit]

    results = []
    for row in candidates:
        item_code = row["item_code"]
        wh = row["warehouse"]
        if dry_run:
            results.append(align_wms_floor_to_erp_for_item(company, wh, item_code, dry_run=True))
        else:
            results.append(align_wms_floor_to_erp_for_item(company, wh, item_code, dry_run=False))

    return {
        "ok": True,
        "dry_run": dry_run,
        "company": company,
        "warehouse": warehouse,
        "candidate_count": len(candidates),
        "results": results,
        "aligned_count": sum(1 for r in results if r.get("ok") and not r.get("dry_run") and r.get("applied_count")),
    }


@frappe.whitelist(methods=["POST"])
def align_wms_floor_to_erp_batch_api(
    company=None,
    warehouse=None,
    item_codes=None,
    min_excess=0.0001,
    limit=500,
    dry_run=1,
):
    if isinstance(item_codes, str):
        item_codes = [c.strip() for c in item_codes.split(",") if c.strip()]
    company = (company or frappe.defaults.get_user_default("Company") or "").strip()
    dry_run = bool(int(dry_run or 0))
    out = align_wms_floor_to_erp_batch(
        company=company,
        warehouse=warehouse,
        item_codes=item_codes,
        min_excess=min_excess,
        limit=cint(limit) or 500,
        dry_run=dry_run,
    )
    if not dry_run:
        frappe.db.commit()
    return out

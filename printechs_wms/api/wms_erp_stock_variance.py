# -*- coding: utf-8 -*-
"""Compare WMS Stock Balance (sum by warehouse) vs ERP Bin actual_qty."""
from __future__ import annotations

import frappe
from frappe import _
from frappe.utils import cint, flt, cstr

from printechs_wms.api.stock_balance_indexes import normalize_stock_balance_warehouse

BALANCE_DT = "WMS Stock Balance"


def _variance_rows(
    company: str,
    warehouse: str | None = None,
    item_code: str | None = None,
    only_mismatch: int = 1,
    min_variance: float = 0.0001,
    limit: int = 500,
) -> list[dict]:
    company = cstr(company).strip()
    if not company:
        frappe.throw(_("company is required"))

    warehouse = normalize_stock_balance_warehouse(warehouse) if warehouse else None
    item_code = cstr(item_code).strip() if item_code else None
    min_variance = abs(flt(min_variance))
    limit = cint(limit) or 500

    params: dict = {"company": company, "limit": limit}
    wms_conds = ["sb.company = %(company)s"]
    if warehouse:
        wms_conds.append("sb.warehouse = %(warehouse)s")
        params["warehouse"] = warehouse
    if item_code:
        wms_conds.append("sb.item_code = %(item_code)s")
        params["item_code"] = item_code

    wms_agg = frappe.db.sql(
        f"""
        SELECT
            sb.warehouse,
            sb.item_code,
            SUM(IFNULL(sb.qty, 0)) AS wms_qty,
            COUNT(*) AS wms_lines
        FROM `tab{BALANCE_DT}` sb
        WHERE {" AND ".join(wms_conds)}
        GROUP BY sb.warehouse, sb.item_code
        """,
        params,
        as_dict=True,
    )

    bin_filters = {}
    if warehouse:
        bin_filters["warehouse"] = warehouse
    if item_code:
        bin_filters["item_code"] = item_code

    bin_rows = frappe.get_all(
        "Bin",
        filters=bin_filters,
        fields=["warehouse", "item_code", "actual_qty"],
        limit_page_length=500000,
    )

    merged: dict[tuple, dict] = {}
    for row in wms_agg:
        key = (row.get("warehouse"), row.get("item_code"))
        merged[key] = {
            "warehouse": key[0],
            "item_code": key[1],
            "wms_qty": flt(row.get("wms_qty")),
            "wms_lines": cint(row.get("wms_lines")),
            "erp_bin_qty": 0.0,
        }

    for row in bin_rows:
        key = (row.get("warehouse"), row.get("item_code"))
        erp_qty = flt(row.get("actual_qty"))
        if key in merged:
            merged[key]["erp_bin_qty"] = erp_qty
        elif erp_qty != 0:
            merged[key] = {
                "warehouse": key[0],
                "item_code": key[1],
                "wms_qty": 0.0,
                "wms_lines": 0,
                "erp_bin_qty": erp_qty,
            }

    item_codes = sorted({k[1] for k in merged if k[1]})
    item_names = {}
    if item_codes:
        for row in frappe.get_all("Item", filters={"name": ["in", item_codes]}, fields=["name", "item_name"]):
            item_names[row.name] = row.item_name

    rows = []
    for (_wh, item), data in merged.items():
        wms_qty = flt(data.get("wms_qty"))
        erp_qty = flt(data.get("erp_bin_qty"))
        variance = wms_qty - erp_qty
        if erp_qty <= 0 and wms_qty > 0:
            status = "WMS only (ERP 0)"
        elif wms_qty <= 0 and erp_qty > 0:
            status = "ERP only (WMS 0)"
        elif wms_qty > erp_qty:
            status = "WMS high"
        elif wms_qty < erp_qty:
            status = "WMS low"
        else:
            status = "Match"

        rows.append(
            {
                "company": company,
                "warehouse": data.get("warehouse"),
                "item_code": item,
                "item_name": item_names.get(item),
                "wms_qty": wms_qty,
                "wms_lines": cint(data.get("wms_lines")),
                "erp_bin_qty": erp_qty,
                "variance": variance,
                "status": status,
            }
        )

    rows.sort(key=lambda r: (-abs(flt(r.get("variance"))), cstr(r.get("item_code"))))

    if only_mismatch:
        rows = [r for r in rows if abs(flt(r.get("variance"))) > min_variance]

    return rows[:limit]


@frappe.whitelist()
def get_wms_erp_stock_variance(
    company=None,
    warehouse=None,
    item_code=None,
    only_mismatch=1,
    min_variance=0.0001,
    limit=500,
):
    """Quick list: WMS sum vs ERP Bin per item/warehouse."""
    company = (company or frappe.defaults.get_user_default("Company") or "").strip()
    rows = _variance_rows(
        company=company,
        warehouse=warehouse,
        item_code=item_code,
        only_mismatch=cint(only_mismatch),
        min_variance=min_variance,
        limit=cint(limit) or 500,
    )
    return {
        "ok": True,
        "company": company,
        "warehouse": warehouse,
        "item_code": item_code,
        "count": len(rows),
        "rows": rows,
    }


@frappe.whitelist()
def get_item_wms_erp_variance(item_code=None, warehouse=None, company=None):
    """One item: totals + bin/carton lines (for Item screen / support)."""
    item_code = cstr(item_code).strip()
    if not item_code:
        frappe.throw(_("item_code is required"))

    company = (company or frappe.defaults.get_user_default("Company") or "").strip()
    warehouse = normalize_stock_balance_warehouse(warehouse) if warehouse else None

    summary_rows = _variance_rows(
        company=company,
        warehouse=warehouse,
        item_code=item_code,
        only_mismatch=0,
        limit=50,
    )

    line_filters = {"company": company, "item_code": item_code}
    if warehouse:
        line_filters["warehouse"] = warehouse

    lines = frappe.get_all(
        BALANCE_DT,
        filters=line_filters,
        fields=["warehouse", "location", "carton", "qty", "reserved_qty", "last_txn_datetime"],
        order_by="warehouse asc, qty desc, location asc",
        limit_page_length=500,
    )

    return {
        "ok": True,
        "item_code": item_code,
        "company": company,
        "warehouse": warehouse,
        "summary": summary_rows,
        "wms_lines": lines,
        "wms_line_count": len(lines),
    }


@frappe.whitelist(methods=["POST"])
def align_wms_floor_to_erp_for_item_api(item_code=None, warehouse=None, company=None, dry_run=0):
    """Reduce WMS floor on one item/warehouse when floor total exceeds ERP Bin."""
    from printechs_wms.api.stock_balance_indexes import normalize_stock_balance_warehouse
    from printechs_wms.api.wms_stock_movement import align_wms_floor_to_erp_for_item

    item_code = cstr(item_code).strip()
    if not item_code:
        frappe.throw(_("item_code is required"))
    warehouse = normalize_stock_balance_warehouse(warehouse)
    if not warehouse:
        frappe.throw(_("warehouse is required"))
    company = (company or frappe.defaults.get_user_default("Company") or "").strip()
    if not company:
        frappe.throw(_("company is required"))

    dry_run = bool(int(dry_run or 0))
    result = align_wms_floor_to_erp_for_item(company, warehouse, item_code, dry_run=dry_run)
    if not dry_run and result.get("ok"):
        frappe.db.commit()
    return result

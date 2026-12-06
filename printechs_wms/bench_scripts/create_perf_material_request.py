# -*- coding: utf-8 -*-
"""
Create a submitted Material Transfer MR for WMS/desktop/mobile perf testing.

Items should already exist on WMS floor (carton) and ERP Bin on from_warehouse.
Use list_pickable_items_for_perf_mr.py to discover item_codes first.

Usage:
  bench --site SITE execute printechs_wms.bench_scripts.create_perf_material_request.execute \\
    --kwargs '{
      "item_codes": "305969,310260,287732",
      "limit": 100,
      "from_warehouse": "Main Warehouse - MAATC",
      "to_warehouse": "011 - Hail - Almoosa - MAATC",
      "company": "Mohammed Abdullah Almousa Trading Company",
      "qty_per_line": 1,
      "submit": 1
    }'

  Auto-pick items (no item_codes):
  bench --site SITE execute printechs_wms.bench_scripts.create_perf_material_request.execute \\
    --kwargs '{"limit":100,"to_warehouse":"011 - Hail - Almoosa - MAATC"}'
"""

from __future__ import annotations

import json

import frappe
from frappe.utils import cint, flt, cstr, nowdate, add_days


def _parse_item_codes(item_codes) -> list[str]:
    if not item_codes:
        return []
    if isinstance(item_codes, (list, tuple)):
        return [cstr(x).strip() for x in item_codes if cstr(x).strip()]
    s = cstr(item_codes).strip()
    if not s:
        return []
    if s.startswith("["):
        try:
            parsed = json.loads(s)
            if isinstance(parsed, list):
                return [cstr(x).strip() for x in parsed if cstr(x).strip()]
        except Exception:
            pass
    return [x.strip() for x in s.split(",") if x.strip()]


def _resolve_items(
    *,
    company: str,
    from_warehouse: str,
    item_codes: list[str],
    limit: int,
    min_wms_qty: float,
    require_carton: int,
    require_erp_bin: int,
) -> list[str]:
    if item_codes:
        return item_codes[:limit]

    from printechs_wms.bench_scripts.list_pickable_items_for_perf_mr import execute as list_execute

    res = list_execute(
        company=company,
        from_warehouse=from_warehouse,
        limit=limit,
        min_wms_qty=min_wms_qty,
        require_carton=require_carton,
        require_erp_bin=require_erp_bin,
        output_json=0,
    )
    return list(res.get("item_codes") or [])[:limit]


def execute(
    item_codes=None,
    limit=100,
    company=None,
    from_warehouse="Main Warehouse - MAATC",
    to_warehouse=None,
    qty_per_line=1,
    submit=1,
    min_wms_qty=1,
    require_carton=1,
    require_erp_bin=1,
    schedule_days=1,
    title=None,
    create_pick_list=0,
):
    frappe.set_user("Administrator")

    company = cstr(company).strip() or frappe.defaults.get_global_default("company")
    if not company:
        frappe.throw("company is required")

    from_warehouse = cstr(from_warehouse).strip()
    to_warehouse = cstr(to_warehouse).strip()
    if not from_warehouse or not to_warehouse:
        frappe.throw("from_warehouse and to_warehouse are required")

    if from_warehouse == to_warehouse:
        frappe.throw("from_warehouse and to_warehouse must differ")

    limit = cint(limit) or 100
    qty_per_line = flt(qty_per_line)
    if qty_per_line <= 0:
        frappe.throw("qty_per_line must be > 0")

    codes = _resolve_items(
        company=company,
        from_warehouse=from_warehouse,
        item_codes=_parse_item_codes(item_codes),
        limit=limit,
        min_wms_qty=min_wms_qty,
        require_carton=cint(require_carton),
        require_erp_bin=cint(require_erp_bin),
    )
    if not codes:
        frappe.throw(
            "No pickable items found. Run list_pickable_items_for_perf_mr or pass item_codes."
        )

    schedule_date = add_days(nowdate(), cint(schedule_days) or 1)
    mr_title = cstr(title).strip() or f"PERF-TEST MR {nowdate()} ({len(codes)} items)"

    mr = frappe.new_doc("Material Request")
    mr.material_request_type = "Material Transfer"
    mr.company = company
    mr.transaction_date = nowdate()
    mr.schedule_date = schedule_date
    mr.set_from_warehouse = from_warehouse
    mr.set_warehouse = to_warehouse

    if frappe.get_meta("Material Request").has_field("from_warehouse_code"):
        wh_code = frappe.db.get_value("Warehouse", from_warehouse, "code")
        if wh_code:
            mr.from_warehouse_code = wh_code

    skipped = []
    for code in codes:
        if not frappe.db.exists("Item", code):
            skipped.append({"item_code": code, "reason": "item_not_found"})
            continue
        if not frappe.db.get_value("Item", code, "is_stock_item"):
            skipped.append({"item_code": code, "reason": "not_stock_item"})
            continue

        wms_ok = frappe.db.sql(
            """
            SELECT SUM(qty) AS q
            FROM `tabWMS Stock Balance`
            WHERE company = %s AND warehouse = %s AND item_code = %s AND IFNULL(qty, 0) > 0
            """,
            (company, from_warehouse, code),
        )[0][0]
        if flt(wms_ok) < qty_per_line and cint(require_carton):
            skipped.append({"item_code": code, "reason": "insufficient_wms_floor"})
            continue

        erp_bin = flt(
            frappe.db.get_value("Bin", {"item_code": code, "warehouse": from_warehouse}, "actual_qty")
        )
        if cint(require_erp_bin) and erp_bin < qty_per_line:
            skipped.append({"item_code": code, "reason": "insufficient_erp_bin"})
            continue

        uom = frappe.db.get_value("Item", code, "stock_uom") or "Nos"
        mr.append(
            "items",
            {
                "item_code": code,
                "qty": qty_per_line,
                "uom": uom,
                "stock_uom": uom,
                "conversion_factor": 1,
                "warehouse": to_warehouse,
                "schedule_date": schedule_date,
            },
        )

    if not mr.items:
        frappe.throw(f"No MR lines added. Skipped: {skipped}")

    mr.insert(ignore_permissions=True)

    if cint(submit):
        mr.submit()

    pick_list_name = None
    if cint(create_pick_list) and mr.docstatus == 1:
        try:
            from printechs_wms.api.stock_entry_mr_transfer import get_or_create_pick_list_for_material_request

            pick_list_name = get_or_create_pick_list_for_material_request(
                mr.name,
                from_warehouse=from_warehouse,
                auto_create=True,
                submit_on_create=False,
            )
        except Exception as exc:
            frappe.log_error(title="PERF MR pick list", message=frappe.get_traceback())
            pick_list_name = f"error: {exc}"

    frappe.db.commit()

    result = {
        "ok": True,
        "material_request": mr.name,
        "docstatus": mr.docstatus,
        "company": company,
        "from_warehouse": from_warehouse,
        "to_warehouse": to_warehouse,
        "lines_added": len(mr.items),
        "lines_requested": len(codes),
        "skipped": skipped,
        "pick_list": pick_list_name,
        "title": mr_title,
    }
    print(json.dumps(result, indent=2, default=str))
    return result

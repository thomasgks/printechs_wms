# -*- coding: utf-8 -*-
"""
List items with WMS floor stock (carton lines) and ERP Bin qty for perf-test MR setup.

Usage:
  bench --site SITE execute printechs_wms.bench_scripts.list_pickable_items_for_perf_mr.execute
  bench --site SITE execute printechs_wms.bench_scripts.list_pickable_items_for_perf_mr.execute \\
    --kwargs '{"limit":100,"from_warehouse":"Main Warehouse - MAATC","company":"..."}'
"""

from __future__ import annotations

import json

import frappe
from frappe.utils import cint, flt, cstr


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


def execute(
    company=None,
    from_warehouse="Main Warehouse - MAATC",
    limit=100,
    min_wms_qty=1,
    require_carton=1,
    require_erp_bin=1,
    item_codes=None,
    output_json=0,
):
    """
    Return items suitable for perf MR: WMS Stock Balance (with carton) + Bin.actual_qty > 0.

    Parameters
    ----------
    item_codes : optional filter (comma-separated or JSON list)
    limit : max items (default 100)
    require_carton : only rows with carton on WMS balance
    require_erp_bin : require ERP Bin actual_qty >= min_wms_qty on from_warehouse
    output_json : if 1, print one JSON line for piping to create script
    """
    frappe.set_user("Administrator")

    company = cstr(company).strip() or frappe.defaults.get_global_default("company")
    from_warehouse = cstr(from_warehouse).strip()
    limit = cint(limit) or 100
    min_wms_qty = flt(min_wms_qty)
    filter_items = _parse_item_codes(item_codes)

    carton_clause = "AND IFNULL(sb.carton, '') != ''" if cint(require_carton) else ""

    params = {
        "company": company,
        "warehouse": from_warehouse,
        "min_qty": min_wms_qty,
        "limit": limit,
    }
    item_filter_sql = ""
    if filter_items:
        placeholders = ", ".join(f"%(_it{i})s" for i in range(len(filter_items)))
        for i, code in enumerate(filter_items):
            params[f"_it{i}"] = code
        item_filter_sql = f"AND sb.item_code IN ({placeholders})"

    rows = frappe.db.sql(
        f"""
        SELECT
            sb.item_code,
            SUM(IFNULL(sb.qty, 0)) AS wms_floor_qty,
            COUNT(DISTINCT CONCAT(IFNULL(sb.location, ''), '|', IFNULL(sb.carton, ''))) AS wms_lines,
            MAX(IFNULL(b.actual_qty, 0)) AS erp_bin_qty
        FROM `tabWMS Stock Balance` sb
        LEFT JOIN `tabBin` b
            ON b.item_code = sb.item_code AND b.warehouse = sb.warehouse
        WHERE sb.company = %(company)s
          AND sb.warehouse = %(warehouse)s
          AND IFNULL(sb.qty, 0) >= %(min_qty)s
          {carton_clause}
          {item_filter_sql}
        GROUP BY sb.item_code
        HAVING wms_floor_qty >= %(min_qty)s
        ORDER BY wms_lines DESC, sb.item_code ASC
        LIMIT %(limit)s
        """,
        params,
        as_dict=True,
    )

    if cint(require_erp_bin):
        rows = [r for r in rows if flt(r.get("erp_bin_qty")) >= min_wms_qty]

    # Sample one carton line per item for pick verification
    detail = []
    for r in rows:
        sample = frappe.db.sql(
            """
            SELECT location, carton, qty, reserved_qty
            FROM `tabWMS Stock Balance`
            WHERE company = %s AND warehouse = %s AND item_code = %s AND IFNULL(qty, 0) > 0
            ORDER BY qty DESC
            LIMIT 1
            """,
            (company, from_warehouse, r.item_code),
            as_dict=True,
        )
        s = sample[0] if sample else {}
        detail.append(
            {
                "item_code": r.item_code,
                "wms_floor_qty": flt(r.wms_floor_qty),
                "wms_lines": cint(r.wms_lines),
                "erp_bin_qty": flt(r.erp_bin_qty),
                "sample_location": s.get("location"),
                "sample_carton": s.get("carton"),
                "sample_line_qty": flt(s.get("qty")),
            }
        )

    codes = [d["item_code"] for d in detail]
    result = {
        "ok": True,
        "company": company,
        "from_warehouse": from_warehouse,
        "count": len(detail),
        "item_codes": codes,
        "items": detail,
    }

    if cint(output_json):
        print(json.dumps(codes))
    else:
        print(json.dumps(result, indent=2, default=str))

    return result

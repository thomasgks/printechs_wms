# -*- coding: utf-8 -*-
"""Verify (and optionally fix) WMS floor vs ERP Bin for a submitted Stock Entry.

Usage:
  bench --site SITE execute printechs_wms.bench_scripts.verify_ste_wms_alignment.run \\
    --kwargs "{'stock_entry_name': 'MAT-STE-2026-22034', 'apply_align': False}"
"""
from __future__ import annotations

import frappe

from printechs_wms.api.wms_erp_stock_variance import get_item_wms_erp_variance
from printechs_wms.api.wms_stock_movement import (
    align_wms_floor_to_erp_for_stock_entry,
    reconcile_stock_entry_transfer,
)


def run(stock_entry_name: str, apply_align: bool = False):
    stock_entry_name = (stock_entry_name or "").strip()
    if not stock_entry_name:
        frappe.throw("stock_entry_name is required")

    se = frappe.get_doc("Stock Entry", stock_entry_name)
    dry = reconcile_stock_entry_transfer(stock_entry_name, dry_run=True)
    align_dry = align_wms_floor_to_erp_for_stock_entry(stock_entry_name, dry_run=True)

    wh_by_item = {row.item_code: row.s_warehouse for row in (se.items or [])}
    item_codes = sorted({g["item_code"] for g in dry.get("gaps") or []})
    variances = []
    for item_code in item_codes:
        variances.append(
            get_item_wms_erp_variance(
                item_code=item_code,
                warehouse=wh_by_item.get(item_code),
                company=se.company,
            )
        )

    align_live = None
    if apply_align:
        align_live = align_wms_floor_to_erp_for_stock_entry(stock_entry_name, dry_run=False)
        frappe.db.commit()

    return {
        "stock_entry": stock_entry_name,
        "reconcile_dry_run": dry,
        "align_dry_run": align_dry,
        "variances_before": variances,
        "align_applied": align_live,
    }

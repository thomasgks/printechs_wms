# -*- coding: utf-8 -*-
from __future__ import annotations

import frappe
from frappe import _
from frappe.utils import cint, flt, cstr

from printechs_wms.api.wms_erp_stock_variance import _variance_rows


def execute(filters=None):
    filters = filters or {}
    columns = get_columns()
    data = get_data(filters)
    return columns, data


def get_columns():
    return [
        {"label": "Status", "fieldname": "status", "fieldtype": "Data", "width": 130},
        {"label": "Item", "fieldname": "item_code", "fieldtype": "Link", "options": "Item", "width": 120},
        {"label": "Item Name", "fieldname": "item_name", "fieldtype": "Data", "width": 200},
        {"label": "Warehouse", "fieldname": "warehouse", "fieldtype": "Link", "options": "Warehouse", "width": 200},
        {"label": "WMS Qty", "fieldname": "wms_qty", "fieldtype": "Float", "width": 100},
        {"label": "ERP Bin Qty", "fieldname": "erp_bin_qty", "fieldtype": "Float", "width": 110},
        {"label": "Variance", "fieldname": "variance", "fieldtype": "Float", "width": 100},
        {"label": "WMS Lines", "fieldname": "wms_lines", "fieldtype": "Int", "width": 90},
        {"label": "Company", "fieldname": "company", "fieldtype": "Link", "options": "Company", "width": 160},
    ]


def get_data(filters):
    company = cstr(filters.get("company") or "").strip()
    if not company:
        company = cstr(frappe.defaults.get_user_default("Company") or "").strip()
    if not company:
        frappe.throw(_("Company is required — set Company in report filters or user default Company."))

    warehouse = cstr(filters.get("warehouse") or "").strip()
    if not warehouse:
        frappe.throw(_("Warehouse is required (select Main Warehouse for floor stock)."))

    return _variance_rows(
        company=company,
        warehouse=warehouse,
        item_code=filters.get("item_code") or None,
        only_mismatch=cint(filters.get("only_mismatch") if filters.get("only_mismatch") is not None else 1),
        min_variance=flt(filters.get("min_variance") or 0.0001),
        limit=cint(filters.get("limit") or 500),
    )

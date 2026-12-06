# -*- coding: utf-8 -*-
"""ERPNext Item already has stock_levels_html on Inventory; hide legacy duplicate custom fields."""

from __future__ import annotations

import frappe


def execute():
	# Native Inventory stock widget (ERPNext 15+)
	if not frappe.db.exists("DocField", {"parent": "Item", "fieldname": "stock_levels_html"}):
		return

	for fieldname in ("wms_stock_levels_section", "wms_stock_levels_html"):
		name = frappe.db.get_value("Custom Field", {"dt": "Item", "fieldname": fieldname})
		if not name:
			continue
		frappe.db.set_value(
			"Custom Field",
			name,
			{"hidden": 1, "insert_after": "stock_levels_html"},
			update_modified=True,
		)

	frappe.clear_cache(doctype="Item")

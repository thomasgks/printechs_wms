# -*- coding: utf-8 -*-
"""Item WMS drilldown moved to public/js/item_wms_stock_drilldown.js (Inventory tab)."""

from __future__ import annotations

import frappe


def execute():
	name = "Stock Level"
	if not frappe.db.exists("Client Script", name):
		return
	if frappe.db.get_value("Client Script", name, "dt") != "Item":
		return
	frappe.db.set_value("Client Script", name, "enabled", 0, update_modified=True)

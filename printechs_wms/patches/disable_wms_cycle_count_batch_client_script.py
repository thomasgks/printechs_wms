# -*- coding: utf-8 -*-
"""Use DocType form JS for WMS Cycle Count Batch (avoid duplicate custom buttons)."""


def execute():
	import frappe

	name = "WMS Cycle Count Batch"
	if frappe.db.exists("Client Script", name):
		frappe.db.set_value("Client Script", name, "enabled", 0, update_modified=False)
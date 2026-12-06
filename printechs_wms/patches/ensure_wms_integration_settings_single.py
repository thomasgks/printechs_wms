"""Ensure WMS Integration Settings single document exists."""

import frappe


def execute():
	if frappe.db.exists("DocType", "WMS Integration Settings"):
		frappe.reload_doc("printechs_wms", "doctype", "wms_integration_settings", force=True)

	if not frappe.db.get_single_value("WMS Integration Settings", "wms_base_url"):
		doc = frappe.get_doc(
			{
				"doctype": "WMS Integration Settings",
				"wms_base_url": "http://wms-api.local",
				"dashboard_stale_warning_seconds": 300,
				"enable_auto_create_pr_draft": 1,
				"enable_auto_create_stock_entry_draft": 1,
			}
		)
		doc.insert(ignore_permissions=True)
		frappe.db.commit()

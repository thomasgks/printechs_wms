"""Safe access to WMS Integration Settings (auto-init if missing)."""

from __future__ import annotations

import frappe


def get_wms_integration_settings():
	"""Return settings doc; create minimal Single if absent."""
	doctype = "WMS Integration Settings"
	try:
		return frappe.get_single(doctype)
	except Exception:
		pass

	if frappe.db.get_value("DocType", doctype, "issingle"):
		doc = frappe.new_doc(doctype)
		doc.wms_base_url = "http://wms-api.local"
		doc.dashboard_stale_warning_seconds = 300
		doc.flags.ignore_mandatory = True
		doc.insert(ignore_permissions=True)
		frappe.db.commit()
		return doc

	# Legacy non-single table (should not happen after repair patch)
	name = "WMS Integration Settings"
	if frappe.db.exists(doctype, name):
		return frappe.get_doc(doctype, name)

	doc = frappe.get_doc(
		{
			"doctype": doctype,
			"name": name,
			"wms_base_url": "http://wms-api.local",
			"dashboard_stale_warning_seconds": 300,
		}
	)
	doc.insert(ignore_permissions=True)
	frappe.db.commit()
	return doc

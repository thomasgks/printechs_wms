"""Use public/js/wms_asn_import.js instead of duplicate Client Script."""

import frappe


def execute():
	for name in ("ASN", "WMS ASN Import"):
		if frappe.db.exists("Client Script", name):
			frappe.db.set_value("Client Script", name, "enabled", 0, update_modified=False)

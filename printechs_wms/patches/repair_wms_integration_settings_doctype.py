"""
Repair WMS Integration Settings: must be issingle=1 with a loadable record.

Sites that had issingle=0 may have Singles rows but an empty `tabWMS Integration Settings` table,
which breaks Form/WMS Integration Settings/WMS Integration Settings.
"""

import frappe


def execute():
	doctype = "WMS Integration Settings"
	if not frappe.db.exists("DocType", doctype):
		return

	frappe.reload_doc("printechs_wms", "doctype", "wms_integration_settings", force=True)
	frappe.db.set_value("DocType", doctype, "issingle", 1)
	frappe.clear_cache(doctype="DocType")

	# Build doc from Singles (if any) or defaults
	base_url = frappe.db.get_single_value(doctype, "wms_base_url")
	if not base_url:
		# legacy: values may exist only as Singles fields before issingle flag was set
		base_url = frappe.db.get_value("Singles", {"doctype": doctype, "field": "wms_base_url"}, "value")

	doc = frappe.get_doc({"doctype": doctype})
	if base_url:
		doc.wms_base_url = base_url
	else:
		doc.wms_base_url = doc.wms_base_url or "http://wms-api.local"

	for field in (
		"dashboard_stale_warning_seconds",
		"default_receiving_warehouse",
		"default_source_warehouse",
		"default_target_warehouse",
		"enable_auto_create_pr_draft",
		"enable_auto_create_stock_entry_draft",
	):
		val = frappe.db.get_single_value(doctype, field)
		if val is not None and val != "":
			setattr(doc, field, val)

	doc.flags.ignore_mandatory = True
	doc.save(ignore_permissions=True)
	frappe.db.commit()

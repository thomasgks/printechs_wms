"""Default WMS ASN naming series: WMS-ASN-EXT-.##### (legacy ASN-.#### kept)."""

import frappe


def execute():
	dt = "WMS ASN"
	if not frappe.db.exists("DocType", dt):
		return

	field = frappe.db.get_value("DocField", {"parent": dt, "fieldname": "naming_series"}, "name")
	if field:
		frappe.db.set_value(
			"DocField",
			field,
			{
				"default": "WMS-ASN-EXT-.#####",
				"options": "WMS-ASN-EXT-.#####\nASN-.####",
			},
			update_modified=False,
		)

	frappe.clear_cache(doctype=dt)

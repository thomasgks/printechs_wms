"""Backfill wms_created_on / wms_modified_on from standard creation/modified."""

import frappe


def execute():
	for dt in ("WMS ASN", "WMS Transfer Order"):
		if not frappe.db.has_column(dt, "wms_created_on"):
			continue
		frappe.db.sql(
			f"""
			UPDATE `tab{dt}`
			SET wms_created_on = IFNULL(wms_created_on, creation),
			    wms_modified_on = IFNULL(wms_modified_on, modified)
			WHERE wms_created_on IS NULL OR wms_modified_on IS NULL
			"""
		)
	frappe.db.commit()

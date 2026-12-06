# -*- coding: utf-8 -*-
"""Remove invalid WMS ASN dashboard link on WMS Transfer Order (asn column does not exist on WMS ASN)."""

from __future__ import annotations

import frappe


def execute():
	if not frappe.db.exists("DocType", "WMS Transfer Order"):
		return

	doc = frappe.get_doc("DocType", "WMS Transfer Order")
	kept = []
	for row in doc.links or []:
		if row.link_doctype == "WMS ASN" and row.link_fieldname == "asn":
			continue
		kept.append(row)

	if len(kept) == len(doc.links or []):
		return

	doc.links = []
	for row in kept:
		doc.append(
			"links",
			{
				"group": row.group,
				"link_doctype": row.link_doctype,
				"link_fieldname": row.link_fieldname,
			},
		)
	doc.save(ignore_permissions=True)
	frappe.clear_cache(doctype="WMS Transfer Order")

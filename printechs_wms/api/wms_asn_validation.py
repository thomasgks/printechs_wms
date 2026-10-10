# -*- coding: utf-8 -*-
"""WMS ASN / Shipment identity validation (ERPNext)."""

from __future__ import annotations

import frappe
from frappe import _
from frappe.utils import cint, cstr


def resolve_supplier_code(supplier: str) -> str:
	if not supplier:
		return ""
	meta = frappe.get_meta("Supplier")
	for fieldname in ("supplier_code", "code", "short_name", "abbreviation"):
		if meta.has_field(fieldname):
			val = frappe.db.get_value("Supplier", supplier, fieldname)
			if cstr(val).strip():
				return cstr(val).strip()
	return cstr(supplier).strip()


def validate_wms_asn(doc, for_submit: bool = False) -> None:
	supplier = cstr(doc.get("supplier")).strip()
	if not supplier:
		if for_submit:
			frappe.throw(_("Supplier is required."))
		return

	doc.supplier_code = resolve_supplier_code(supplier)

	shipment_number = cstr(doc.get("shipment_number") or "").strip()
	purchase_order = cstr(doc.get("purchase_order") or "").strip()

	if for_submit or cint(doc.docstatus) == 1:
		if not shipment_number and not purchase_order:
			frappe.throw(
				_(
					"Enter Shipment Number or Purchase Order. "
					"When Shipment Number is not available, PO is used as the shipment reference."
				)
			)

		key_field = "shipment_number" if shipment_number else "purchase_order"
		key_val = shipment_number if shipment_number else purchase_order

		dup = frappe.db.get_value(
			"WMS ASN",
			{
				"supplier_code": doc.supplier_code,
				key_field: key_val,
				"name": ["!=", doc.name],
				"docstatus": ["<", 2],
			},
			"name",
		)
		if dup:
			frappe.throw(
				_(
					"Another Shipment already exists for supplier {0} with the same {1} ({2}): {3}"
				).format(doc.supplier_code, key_field.replace("_", " "), key_val, dup)
			)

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


def find_active_wms_asn_by_shipment_number(
	shipment_number: str,
	*,
	exclude_name: str | None = None,
) -> str | None:
	shipment_number = cstr(shipment_number).strip()
	if not shipment_number:
		return None
	filters: dict = {
		"shipment_number": shipment_number,
		"docstatus": ["<", 2],
	}
	if exclude_name:
		filters["name"] = ["!=", exclude_name]
	return frappe.db.get_value("WMS ASN", filters, "name", order_by="modified desc")


def find_existing_wms_asn_for_import(
	*,
	shipment_number: str | None = None,
	purchase_order: str | None = None,
	supplier: str | None = None,
) -> str | None:
	"""Block Excel import when business ASN / PO already exists on an active WMS ASN."""
	shipment_number = cstr(shipment_number).strip()
	if shipment_number:
		found = find_active_wms_asn_by_shipment_number(shipment_number)
		if found:
			return found

	purchase_order = cstr(purchase_order).strip()
	if purchase_order and supplier:
		supplier_code = resolve_supplier_code(supplier)
		return frappe.db.get_value(
			"WMS ASN",
			{
				"supplier_code": supplier_code,
				"purchase_order": purchase_order,
				"docstatus": ["<", 2],
			},
			"name",
			order_by="modified desc",
		)
	return None


def validate_wms_asn(doc, for_submit: bool = False) -> None:
	supplier = cstr(doc.get("supplier")).strip()
	if not supplier:
		if for_submit:
			frappe.throw(_("Supplier is required."))
		return

	doc.supplier_code = resolve_supplier_code(supplier)

	shipment_number = cstr(doc.get("shipment_number") or "").strip()
	purchase_order = cstr(doc.get("purchase_order") or "").strip()

	if shipment_number:
		dup = find_active_wms_asn_by_shipment_number(shipment_number, exclude_name=doc.name)
		if dup:
			frappe.throw(
				_(
					"Shipment Number {0} is already used on WMS ASN {1}. "
					"Each ASN Number must be unique."
				).format(shipment_number, dup)
			)

	if for_submit or cint(doc.docstatus) == 1:
		if not shipment_number and not purchase_order:
			frappe.throw(
				_(
					"Enter Shipment Number or Purchase Order. "
					"When Shipment Number is not available, PO is used as the shipment reference."
				)
			)

		if not shipment_number and purchase_order:
			dup = frappe.db.get_value(
				"WMS ASN",
				{
					"supplier_code": doc.supplier_code,
					"purchase_order": purchase_order,
					"name": ["!=", doc.name],
					"docstatus": ["<", 2],
				},
				"name",
			)
			if dup:
				frappe.throw(
					_(
						"Another Shipment already exists for supplier {0} with the same Purchase Order ({1}): {2}"
					).format(doc.supplier_code, purchase_order, dup)
				)

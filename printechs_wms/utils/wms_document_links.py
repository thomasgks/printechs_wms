# -*- coding: utf-8 -*-
"""Link WMS ASN / Transfer Order / Purchase Receipt ↔ Stock Entry for ERP Connections."""
from __future__ import annotations

import frappe
from frappe.utils import cstr

ASN_DOCTYPE = "WMS ASN"
TO_DOCTYPE = "WMS Transfer Order"
PR_DOCTYPE = "Purchase Receipt"
SE_DOCTYPE = "Stock Entry"


def _has_field(doctype: str, fieldname: str) -> bool:
	try:
		return frappe.get_meta(doctype).has_field(fieldname)
	except Exception:
		return False


def _set_link(doc, fieldname: str, value: str | None) -> bool:
	value = cstr(value).strip()
	if not value or not _has_field(doc.doctype, fieldname):
		return False
	if cstr(doc.get(fieldname)).strip() == value:
		return False
	doc.set(fieldname, value)
	return True


def resolve_wms_asn_name(
	*,
	asn_no: str | None = None,
	transfer_order: str | None = None,
) -> str | None:
	"""Resolve WMS ASN document name from asn_no and/or Transfer Order link."""
	asn_no = cstr(asn_no).strip()
	if asn_no and frappe.db.exists(ASN_DOCTYPE, asn_no):
		return asn_no
	if asn_no:
		by_ship = frappe.db.get_value(ASN_DOCTYPE, {"shipment_number": asn_no}, "name")
		if by_ship:
			return by_ship
	to_name = cstr(transfer_order).strip()
	if to_name and frappe.db.exists(TO_DOCTYPE, to_name):
		linked = frappe.db.get_value(TO_DOCTYPE, to_name, "asn")
		if linked and frappe.db.exists(ASN_DOCTYPE, linked):
			return linked
	return None


def resolve_transfer_order_name(
	*,
	transfer_order: str | None = None,
	to_title: str | None = None,
) -> str | None:
	to_name = cstr(transfer_order).strip()
	if to_name and frappe.db.exists(TO_DOCTYPE, to_name):
		return to_name
	title = cstr(to_title).strip()
	if title:
		found = frappe.db.get_value(TO_DOCTYPE, {"to_title": title, "docstatus": ["<", 2]}, "name")
		if found:
			return found
	return None


def link_purchase_receipt_to_wms_asn(
	pr_doc,
	asn_name: str | None,
	*,
	update_asn_header_link: bool = True,
	only_if_asn_pr_empty: bool = True,
) -> bool:
	"""Set PR → ASN and optionally ASN → purchase_receipt (first / primary PR)."""
	asn_name = cstr(asn_name).strip()
	if not asn_name or not frappe.db.exists(ASN_DOCTYPE, asn_name):
		return False

	pr_name = pr_doc.name if getattr(pr_doc, "name", None) else None
	changed = _set_link(pr_doc, "custom_wms_asn", asn_name)

	if pr_name and update_asn_header_link and _has_field(ASN_DOCTYPE, "purchase_receipt"):
		current = frappe.db.get_value(ASN_DOCTYPE, asn_name, "purchase_receipt")
		if not only_if_asn_pr_empty or not current:
			if current != pr_name:
				frappe.db.set_value(
					ASN_DOCTYPE,
					asn_name,
					"purchase_receipt",
					pr_name,
					update_modified=False,
				)

	return changed


def apply_wms_links_to_stock_entry(
	se_doc,
	*,
	asn_no: str | None = None,
	transfer_order: str | None = None,
	purchase_receipt: str | None = None,
	to_title: str | None = None,
	payload: dict | None = None,
) -> dict:
	"""
	Set Stock Entry custom link fields from explicit args or payload keys:
	asn_no, transfer_order, purchase_receipt / purchase_receipt_no, to_title.
	"""
	if payload:
		asn_no = asn_no or payload.get("asn_no") or payload.get("asn_name")
		transfer_order = transfer_order or payload.get("transfer_order") or payload.get("wms_transfer_order")
		purchase_receipt = purchase_receipt or payload.get("purchase_receipt") or payload.get("purchase_receipt_no")
		to_title = to_title or payload.get("to_title")

	to_resolved = resolve_transfer_order_name(transfer_order=transfer_order, to_title=to_title)
	asn_resolved = resolve_wms_asn_name(asn_no=asn_no, transfer_order=to_resolved)

	changed = False
	if asn_resolved:
		changed = _set_link(se_doc, "custom_wms_asn", asn_resolved) or changed
	if to_resolved:
		changed = _set_link(se_doc, "custom_wms_transfer_order", to_resolved) or changed
	pr_name = cstr(purchase_receipt).strip()
	if pr_name and frappe.db.exists(PR_DOCTYPE, pr_name):
		changed = _set_link(se_doc, "custom_wms_purchase_receipt", pr_name) or changed

	return {
		"wms_asn": asn_resolved,
		"wms_transfer_order": to_resolved,
		"purchase_receipt": pr_name or None,
		"links_updated": changed,
	}

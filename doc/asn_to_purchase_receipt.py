# REFERENCE — canonical code: printechs_wms/printechs_wms/api/asn_to_purchase_receipt.py
#
# WMS mode=grouped + pr_group_policy=batch (one PR per receiving batch).
# Shipment: do not set Link custom_shipment_no unless Shipment Master exists (see main API).

from __future__ import annotations

import json
from collections import defaultdict

import frappe
from frappe import _

WMS_BATCH_DESC_PREFIX = "WMS-BATCH:"


def _asn_link_fields_on_purchase_receipt():
	fields = []
	for candidate in (
		"advance_shipping_notice",
		"custom_advance_shipping_notice",
		"asn_no",
		"custom_asn_no",
		"custom_asn",
		"shipment",
		"custom_shipment_no",
	):
		if frappe.get_meta("Purchase Receipt").has_field(candidate):
			fields.append(candidate)
	return fields


def _purchase_receipt_names_for_asn(asn_no: str, include_draft: bool, include_cancelled: bool):
	asn_no = (asn_no or "").strip()
	if not asn_no:
		return []

	docstatus = []
	if include_draft:
		docstatus.append(0)
	docstatus.append(1)
	if include_cancelled:
		docstatus.append(2)
	if not docstatus:
		docstatus = [0, 1]

	names = set()
	for field in _asn_link_fields_on_purchase_receipt():
		for row in frappe.get_all(
			"Purchase Receipt",
			filters={field: asn_no, "docstatus": ["in", docstatus]},
			fields=["name"],
			limit_page_length=500,
		):
			names.add(row.name)

	# Batch PRs tagged WMS-BATCH:* on description (grouped WMS posts)
	desc_like = f"{WMS_BATCH_DESC_PREFIX}%"
	for row in frappe.get_all(
		"Purchase Receipt",
		filters={"description": ["like", desc_like], "docstatus": ["in", docstatus]},
		fields=["name"],
		limit_page_length=500,
	):
		names.add(row.name)

	return sorted(names)


@frappe.whitelist()
def get_purchase_receipts_for_asn(asn_no=None, include_draft=1, include_cancelled=0):
	"""
	Desktop Sync: list all Purchase Receipts for an ASN (multi-batch / partial receive).
	Returns message = [ { name, title, docstatus, posting_date, status }, ... ].
	"""
	asn_no = (asn_no or "").strip()
	if not asn_no:
		frappe.throw(_("asn_no is required"))

	include_draft = int(include_draft or 0)
	include_cancelled = int(include_cancelled or 0)
	pr_names = _purchase_receipt_names_for_asn(asn_no, include_draft, include_cancelled)

	rows = []
	for name in pr_names:
		fields = ["name", "title", "docstatus", "posting_date", "status", "description"]
		data = frappe.db.get_value("Purchase Receipt", name, fields, as_dict=True)
		if not data:
			continue
		rows.append(
			{
				"name": data.name,
				"title": data.title,
				"docstatus": data.docstatus,
				"posting_date": str(data.posting_date) if data.posting_date else None,
				"status": data.status,
				"description": data.description,
			}
		)

	rows.sort(key=lambda r: (r.get("posting_date") or "", r.get("name") or ""), reverse=True)
	return rows


def _parse_lines(lines):
	if lines is None:
		return []
	if isinstance(lines, str):
		try:
			lines = json.loads(lines)
		except Exception:
			return []
	if not isinstance(lines, list):
		return []
	return lines


def _line_qty(line):
	try:
		return int(round(float(line.get("received_qty") or line.get("qty") or 0)))
	except Exception:
		return 0


def _pr_description_for_group(group_key: str) -> str:
	return f"{WMS_BATCH_DESC_PREFIX}{group_key}"


def _find_purchase_receipt_for_group(asn_no: str, group_key: str):
	"""Draft PR tagged with this WMS batch, or submitted PR already tagged (idempotent retry)."""
	desc = _pr_description_for_group(group_key)
	filters = {"docstatus": ["<", 2], "description": desc}
	rows = frappe.get_all(
		"Purchase Receipt",
		filters=filters,
		fields=["name", "docstatus"],
		order_by="modified desc",
		limit=1,
	)
	if rows:
		return rows[0].name

	# Optional: link ASN on PR if your DocType has a custom field
	asn_field = None
	for candidate in ("custom_advance_shipping_notice", "custom_asn", "shipment"):
		if frappe.get_meta("Purchase Receipt").has_field(candidate):
			asn_field = candidate
			break
	if asn_field:
		rows = frappe.get_all(
			"Purchase Receipt",
			filters={asn_field: asn_no, "docstatus": 0, "description": desc},
			fields=["name"],
			limit=1,
		)
		if rows:
			return rows[0].name
	return None


def _set_custom_shipment_no(pr, shipment_no):
	"""Set Shipment Number only when it is a real linked document.

	WMS ASN.shipment_number can hold a reference such as ASN-01112026.
	Purchase Receipt.custom_shipment_no is a Link to Shipment Master
	(SHIP-2026-#####). Copying the ASN reference fails save with
	LinkValidationError. The field is optional, so leave it empty.
	"""
	shipment_no = (shipment_no or "").strip()
	if not shipment_no:
		return
	meta = frappe.get_meta("Purchase Receipt")
	field = meta.get_field("custom_shipment_no") if meta else None
	if not field:
		return
	if field.fieldtype == "Link" and field.options:
		if not frappe.db.exists(field.options, shipment_no):
			return
	pr.set("custom_shipment_no", shipment_no)


def _create_purchase_receipt_header(asn_no, supplier, warehouse, company, title, group_key, shipment_no=None):
	pr = frappe.new_doc("Purchase Receipt")
	pr.supplier = supplier
	pr.set_posting_time = 1
	pr.description = _pr_description_for_group(group_key)
	if title:
		pr.title = title
	for asn_field in ("custom_advance_shipping_notice", "custom_asn", "shipment"):
		if frappe.get_meta("Purchase Receipt").has_field(asn_field):
			pr.set(asn_field, asn_no)
			break
	_set_custom_shipment_no(pr, shipment_no)
	if warehouse:
		pr.set_warehouse = warehouse
	if company and frappe.get_meta("Purchase Receipt").has_field("company"):
		pr.company = company
	return pr


def _resolve_supplier_from_asn(asn_no: str) -> str:
	for doctype in ("Advance Shipping Notice", "ASN", "tabAdvance Shipping Notice"):
		if not frappe.db.exists("DocType", doctype):
			continue
		meta = frappe.get_meta(doctype)
		if not meta:
			continue
		name = frappe.db.get_value(doctype, {"name": asn_no}, "name") or frappe.db.get_value(
			doctype, {"title": asn_no}, "name"
		)
		if not name:
			continue
		for sup_field in ("supplier", "supplier_name"):
			if meta.has_field(sup_field):
				sup = frappe.db.get_value(doctype, name, sup_field)
				if sup:
					return sup
	return ""


def _append_pr_item(pr, item_code, qty, warehouse, carton_id=None):
	row = pr.append(
		"items",
		{
			"item_code": item_code,
			"qty": qty,
			"received_qty": qty,
			"rejected_qty": 0,
		},
	)
	if warehouse:
		row.warehouse = warehouse
	for carton_field in ("custom_carton_id", "carton_id", "custom_supplier_carton"):
		if frappe.get_meta("Purchase Receipt Item").has_field(carton_field):
			row.set(carton_field, carton_id)
			break
	return row


def _receive_asn_grouped(payload: dict):
	asn_no = (payload.get("asn_no") or payload.get("asn_name") or "").strip()
	if not asn_no:
		frappe.throw(_("asn_no is required"))

	lines = _parse_lines(payload.get("lines"))
	if not lines:
		frappe.throw(_("lines[] is required"))

	warehouse = payload.get("warehouse") or payload.get("default_receiving_warehouse_code")
	company = payload.get("company")
	title = payload.get("title") or ""
	shipment_no = (
		payload.get("custom_shipment_no") or payload.get("shipment_no") or ""
	).strip()
	supplier = payload.get("supplier") or _resolve_supplier_from_asn(asn_no)
	if not supplier:
		frappe.throw(_("Could not resolve supplier for ASN {0}").format(asn_no))

	groups = defaultdict(list)
	default_group = (payload.get("wms_batch_id") or "").strip()
	for line in lines:
		group_key = (line.get("pr_group_key") or default_group or "default").strip()
		qty = _line_qty(line)
		item_code = (line.get("item_code") or "").strip()
		if not item_code or qty <= 0:
			continue
		groups[group_key].append(
			{
				"item_code": item_code,
				"received_qty": qty,
				"carton_id": (line.get("carton_id") or "").strip() or None,
			}
		)

	if not groups:
		frappe.throw(_("No valid lines with received_qty > 0"))

	created_or_updated = []
	for group_key, group_lines in groups.items():
		pr_name = _find_purchase_receipt_for_group(asn_no, group_key)
		if pr_name:
			pr = frappe.get_doc("Purchase Receipt", pr_name)
			if pr.docstatus == 1:
				created_or_updated.append(pr.name)
				continue
			_set_custom_shipment_no(pr, shipment_no)
		else:
			pr = _create_purchase_receipt_header(
				asn_no, supplier, warehouse, company, title, group_key, shipment_no
			)

		for gl in group_lines:
			_append_pr_item(
				pr,
				gl["item_code"],
				gl["received_qty"],
				warehouse,
				gl.get("carton_id"),
			)

		pr.flags.ignore_permissions = True
		pr.save()

		if int(payload.get("make_pr") or 0):
			if pr.docstatus == 0:
				pr.submit()

		created_or_updated.append(pr.name)

	primary = created_or_updated[0]
	return {
		"purchase_receipt": primary,
		"purchase_receipt_no": primary,
		"purchase_receipt_name": primary,
		"purchase_receipts": created_or_updated,
		"mode": "grouped",
	}


@frappe.whitelist()
def receive_asn_and_create_purchase_receipt(**kwargs):
	"""
	WMS inbound PR endpoint.

	When mode=grouped (or pr_group_policy=batch), creates/updates one Purchase Receipt
	per pr_group_key (WMS receiving batch id). Does not increment into unrelated submitted PRs.
	"""
	payload = frappe._dict(kwargs)
	if payload.get("lines") and isinstance(payload.get("lines"), str):
		try:
			payload.lines = json.loads(payload.lines)
		except Exception:
			pass

	mode = (payload.get("mode") or "").strip().lower()
	if mode == "grouped" or payload.get("pr_group_policy") == "batch":
		result = _receive_asn_grouped(payload)
		return {"message": result}

	frappe.throw(
		_(
			"Unsupported mode {0}. WMS sends mode=grouped — merge this file into your printechs_wms app or add a grouped branch at the top of your existing receive_asn_and_create_purchase_receipt."
		).format(mode or "increment")
	)

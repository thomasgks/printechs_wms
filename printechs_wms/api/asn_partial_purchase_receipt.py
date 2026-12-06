# -*- coding: utf-8 -*-
"""Partial ASN receiving batches → Draft Purchase Receipt (manager submits in ERP)."""
from __future__ import annotations

import frappe
from frappe import _
from frappe.utils import flt, getdate, now_datetime

from printechs_wms.api.asn_to_purchase_receipt import (
	_acquire_asn_lock,
	_as_flt,
	_as_int,
	_get_payload,
	_group_items,
	_has_field,
	_release_asn_lock,
	_resolve_shipment_no_from_asn,
	_set_if_exists,
	GROUP_BY_ITEM_ONLY,
	RATE_GROUP_PRECISION,
)

API_VERSION = "asn_partial_pr_v1"

ASN_DOCTYPE = "WMS ASN"
ASN_ITEM_DOCTYPE = "WMS ASN Item"
BATCH_DT = "WMS ASN Receiving Batch"
RECEIVED_FIELD = "received_qty"
POSTED_FIELD = "posted_qty"


def _as_str(v) -> str:
	return "" if v is None else str(v).strip()


def _resolve_asn_item_row(asn_no: str, line: dict) -> frappe.model.document.Document | None:
	child_name = _as_str(line.get("row_name") or line.get("child_name") or line.get("name"))
	item_code = _as_str(line.get("item_code"))
	carton_id = _as_str(line.get("carton_id"))

	if child_name and frappe.db.exists(ASN_ITEM_DOCTYPE, child_name):
		row = frappe.get_doc(ASN_ITEM_DOCTYPE, child_name)
		if row.parent == asn_no:
			return row

	rows = frappe.get_all(
		ASN_ITEM_DOCTYPE,
		filters={"parent": asn_no, "parenttype": ASN_DOCTYPE},
		fields=["name", "item_code", "carton_id", RECEIVED_FIELD, POSTED_FIELD, "unit_cost"],
	)
	matches = []
	for r in rows:
		if item_code and r.item_code != item_code:
			continue
		if carton_id and _as_str(r.carton_id) != carton_id:
			continue
		matches.append(r)

	if len(matches) == 1:
		return frappe.get_doc(ASN_ITEM_DOCTYPE, matches[0].name)
	if child_name:
		return None
	if item_code and not carton_id and len(matches) == 1:
		return frappe.get_doc(ASN_ITEM_DOCTYPE, matches[0].name)
	return None


def _available_to_post(row) -> float:
	received = flt(row.get(RECEIVED_FIELD))
	posted = flt(row.get(POSTED_FIELD)) if _has_field(ASN_ITEM_DOCTYPE, POSTED_FIELD) else 0.0
	return max(0.0, received - posted)


def _build_batch_lines(asn_no: str, lines: list[dict]) -> tuple[list[dict], list[dict]]:
	"""Return (batch_lines, errors)."""
	batch_lines = []
	errors = []

	for i, line in enumerate(lines, start=1):
		if not isinstance(line, dict):
			errors.append({"line": i, "error": "line must be an object"})
			continue

		qty_req = _as_flt(line.get("qty"))
		if qty_req <= 0:
			errors.append({"line": i, "error": "qty must be > 0"})
			continue

		row = _resolve_asn_item_row(asn_no, line)
		if not row:
			errors.append({"line": i, "error": "ASN item row not found", "line_data": line})
			continue

		avail = _available_to_post(row)
		qty = min(qty_req, avail)
		if qty <= 0:
			errors.append(
				{
					"line": i,
					"error": "no quantity available to post (check received vs posted)",
					"row_name": row.name,
					"received": flt(row.get(RECEIVED_FIELD)),
					"posted": flt(row.get(POSTED_FIELD)),
				}
			)
			continue

		batch_lines.append(
			{
				"asn_item_row": row.name,
				"item_code": row.item_code,
				"carton_id": row.carton_id,
				"qty": qty,
				"unit_cost": flt(row.get("unit_cost")),
				"idx": row.idx,
			}
		)

	return batch_lines, errors


def _group_batch_for_pr(batch_lines: list[dict], group_items: int, rate_precision: int) -> dict:
	rows = [
		{
			"item_code": bl["item_code"],
			RECEIVED_FIELD: bl["qty"],
			"unit_cost": bl.get("unit_cost"),
			"idx": bl.get("idx"),
		}
		for bl in batch_lines
	]
	return _group_items(rows, RECEIVED_FIELD, group_items, rate_precision=rate_precision)


def _create_draft_pr(asn_no: str, warehouse: str, grouped: dict, batch_ref: str) -> frappe.model.document.Document:
	supplier = frappe.db.get_value(ASN_DOCTYPE, asn_no, "supplier")
	if not supplier:
		frappe.throw(_("Supplier missing on ASN {0}").format(asn_no))

	pr = frappe.new_doc("Purchase Receipt")
	pr.flags.ignore_permissions = True
	pr.supplier = supplier
	pr.posting_date = getdate(now_datetime())
	_set_if_exists(pr, "set_warehouse", warehouse)

	from printechs_wms.api.asn_to_purchase_receipt import (
		_apply_shipment_from_asn_to_pr_header,
		_shipment_value_for_pr_item,
	)

	_apply_shipment_from_asn_to_pr_header(pr, asn_no)
	item_shipment = _shipment_value_for_pr_item(asn_no)

	purchase_order = frappe.db.get_value(ASN_DOCTYPE, asn_no, "purchase_order")
	if purchase_order:
		_set_if_exists(pr, "purchase_order", purchase_order)

	remarks = (pr.get("remarks") or "").strip()
	tag = f"WMS_ASN_BATCH:{batch_ref}"
	pr.remarks = f"{remarks}\n{tag}".strip() if remarks else tag

	for g in grouped.values():
		item_row = {
			"item_code": g["item_code"],
			"qty": g["qty"],
			"warehouse": warehouse,
			"rate": g.get("rate") or 0,
		}
		if item_shipment:
			item_row["shipment_no"] = item_shipment
		pr.append("items", item_row)

	try:
		pr.set_missing_values()
	except Exception:
		pass

	pr.flags.ignore_mandatory = True
	pr.insert()

	from printechs_wms.utils.wms_document_links import link_purchase_receipt_to_wms_asn

	link_purchase_receipt_to_wms_asn(pr, asn_no, only_if_asn_pr_empty=False)
	return pr


def _apply_posted_qty_delta(batch_name: str, sign: int) -> None:
	"""sign=+1 on PR submit, -1 on cancel."""
	batch = frappe.get_doc(BATCH_DT, batch_name)
	if not _has_field(ASN_ITEM_DOCTYPE, POSTED_FIELD):
		return

	for line in batch.get("lines") or []:
		row_name = line.asn_item_row
		qty = flt(line.qty) * sign
		if not row_name or qty == 0:
			continue
		current = flt(frappe.db.get_value(ASN_ITEM_DOCTYPE, row_name, POSTED_FIELD))
		new_val = max(0.0, current + qty)
		frappe.db.set_value(ASN_ITEM_DOCTYPE, row_name, POSTED_FIELD, new_val, update_modified=False)


def on_purchase_receipt_submit(doc, method=None):
	batch_name = frappe.db.get_value(BATCH_DT, {"purchase_receipt": doc.name}, "name")
	if not batch_name:
		return
	frappe.db.set_value(BATCH_DT, batch_name, "pr_docstatus", "Submitted", update_modified=True)
	_apply_posted_qty_delta(batch_name, sign=1)


def on_purchase_receipt_cancel(doc, method=None):
	batch_name = frappe.db.get_value(BATCH_DT, {"purchase_receipt": doc.name}, "name")
	if not batch_name:
		return
	frappe.db.set_value(BATCH_DT, batch_name, "pr_docstatus", "Cancelled", update_modified=True)
	_apply_posted_qty_delta(batch_name, sign=-1)


@frappe.whitelist(methods=["POST"])
def create_partial_purchase_receipt_from_batch(
	asn_no=None,
	batch_ref=None,
	warehouse=None,
	lines=None,
	group_items=1,
	rate_precision=None,
):
	"""
	Mobile: after a carton batch is complete, create Draft Purchase Receipt for that batch only.

	Payload:
	  asn_no, batch_ref (unique idempotency key), warehouse,
	  lines: [{ row_name | item_code+carton_id, qty }]

	Does NOT submit PR — manager submits in ERPNext.
	"""
	payload = _get_payload()
	asn_no = _as_str(asn_no or payload.get("asn_no"))
	batch_ref = _as_str(batch_ref or payload.get("batch_ref"))
	warehouse = _as_str(warehouse or payload.get("warehouse"))
	group_items = _as_int(payload.get("group_items", group_items), 1)
	rate_precision = _as_int(payload.get("rate_precision", rate_precision or RATE_GROUP_PRECISION), RATE_GROUP_PRECISION)

	raw_lines = lines if lines is not None else payload.get("lines") or payload.get("items")
	if isinstance(raw_lines, str):
		raw_lines = frappe.parse_json(raw_lines)

	if not asn_no:
		frappe.throw(_("asn_no is required"))
	if not batch_ref:
		frappe.throw(_("batch_ref is required"))
	if not warehouse:
		frappe.throw(_("warehouse is required"))
	if not isinstance(raw_lines, list) or not raw_lines:
		frappe.throw(_("lines must be a non-empty list"))

	if not frappe.db.exists(ASN_DOCTYPE, asn_no):
		frappe.throw(_("{0} not found: {1}").format(ASN_DOCTYPE, asn_no))

	if frappe.db.exists(BATCH_DT, batch_ref):
		existing = frappe.get_doc(BATCH_DT, batch_ref)
		return {
			"ok": True,
			"api_version": API_VERSION,
			"idempotent": True,
			"batch_ref": batch_ref,
			"purchase_receipt": existing.purchase_receipt,
			"pr_docstatus": existing.pr_docstatus,
			"message": _("Batch already processed; returning linked Purchase Receipt."),
		}

	lock_name = None
	try:
		lock_name = _acquire_asn_lock(asn_no)

		batch_lines, line_errors = _build_batch_lines(asn_no, raw_lines)
		if not batch_lines:
			frappe.throw(_("No valid lines to post"), title=_("Partial receipt failed"), exc=frappe.ValidationError)

		grouped = _group_batch_for_pr(batch_lines, group_items, rate_precision)
		if not grouped:
			frappe.throw(_("No quantities to post after grouping"))

		pr = _create_draft_pr(asn_no, warehouse, grouped, batch_ref)

		batch = frappe.get_doc(
			{
				"doctype": BATCH_DT,
				"batch_ref": batch_ref,
				"asn": asn_no,
				"warehouse": warehouse,
				"purchase_receipt": pr.name,
				"pr_docstatus": "Draft",
				"lines": [
					{
						"asn_item_row": bl["asn_item_row"],
						"item_code": bl["item_code"],
						"carton_id": bl.get("carton_id"),
						"qty": bl["qty"],
					}
					for bl in batch_lines
				],
			}
		)
		batch.insert(ignore_permissions=True)

		if _has_field(ASN_DOCTYPE, "purchase_receipt"):
			frappe.db.set_value(ASN_DOCTYPE, asn_no, "purchase_receipt", pr.name, update_modified=True)

		frappe.db.commit()

		return {
			"ok": True,
			"api_version": API_VERSION,
			"idempotent": False,
			"batch_ref": batch_ref,
			"batch_name": batch.name,
			"asn_no": asn_no,
			"purchase_receipt": pr.name,
			"docstatus": pr.docstatus,
			"submitted": False,
			"pr_lines": len(pr.items),
			"source_batch_lines": len(batch_lines),
			"line_errors": line_errors,
			"group_mode": ("item_only_weighted_avg" if (group_items and GROUP_BY_ITEM_ONLY) else "item_and_rate"),
		}
	finally:
		_release_asn_lock(lock_name)


@frappe.whitelist()
def get_partial_batches_for_asn(asn_no: str | None = None):
	"""List receiving batches (and linked PR status) for an ASN."""
	asn_no = _as_str(asn_no or frappe.form_dict.get("asn_no"))
	if not asn_no:
		frappe.throw(_("asn_no is required"))

	rows = frappe.get_all(
		BATCH_DT,
		filters={"asn": asn_no},
		fields=["name", "batch_ref", "purchase_receipt", "pr_docstatus", "warehouse", "creation"],
		order_by="creation desc",
	)
	return {"ok": True, "api_version": API_VERSION, "asn_no": asn_no, "batches": rows}


@frappe.whitelist()
def get_purchase_receipts_for_asn(asn_no=None, include_draft=1, include_cancelled=0):
	"""Alias for WMS workers that call the partial PR module path."""
	from printechs_wms.api.asn_to_purchase_receipt import get_purchase_receipts_for_asn as _list_prs

	return _list_prs(asn_no=asn_no, include_draft=include_draft, include_cancelled=include_cancelled)

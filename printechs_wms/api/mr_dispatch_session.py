# -*- coding: utf-8 -*-
"""
Material Request dispatch session: many cartons → one Draft Stock Entry → submit on complete.

Mobile: start (optional) → append per carton scan → complete (auto-submit).
"""

from __future__ import annotations

import json
import frappe
from frappe import _
from frappe.utils import flt, getdate, nowdate, nowtime, cint

from printechs_wms.api.desktop_stock_entry import (
	_find_existing_by_external_ref,
	_resolve_warehouse,
	_set_if_exists,
	_tag_remarks,
	_get_payload,
	_parse_json_if_str,
	_cstr,
	_flt,
	_as_int,
	API_VERSION,
)
from printechs_wms.api.material_request import _mr_item_progress
from printechs_wms.api.stock_entry_material_request import apply_material_request_to_stock_entry
from printechs_wms.api.stock_entry_mr_transfer import (
	configure_mr_transfer_stock_entry,
	finalize_mr_transfer_stock_entry,
)
from printechs_wms.api.wms_stock_movement import (
	apply_transfer_out,
	reconcile_stock_entry_transfer,
	validate_transfer_out_items,
	validate_bin_locations_for_transfer,
)


def _payload() -> dict:
	p = _get_payload()
	return _parse_json_if_str(p, p) if p is not None else {}


def _ensure_dispatch_ref(payload: dict) -> str:
	ref = _cstr(payload.get("dispatch_ref") or payload.get("external_ref"))
	if ref:
		return ref
	mr = _cstr(payload.get("material_request"))
	if not mr:
		frappe.throw(_("dispatch_ref or material_request is required"))
	return f"MR-DSP:{mr}:{frappe.generate_hash(length=12)}"


def _load_draft_se(dispatch_ref: str) -> frappe.model.document.Document | None:
	name = _find_existing_by_external_ref(dispatch_ref)
	if not name:
		return None
	doc = frappe.get_doc("Stock Entry", name)
	if doc.docstatus == 2:
		frappe.throw(_("Stock Entry {0} is cancelled").format(name))
	if doc.docstatus == 1:
		return doc
	return doc


def _validate_submitted_mr(material_request: str) -> frappe.model.document.Document:
	if not frappe.db.exists("Material Request", material_request):
		frappe.throw(_("Material Request not found: {0}").format(material_request))
	mr = frappe.get_doc("Material Request", material_request)
	if mr.docstatus != 1:
		frappe.throw(
			_("Material Request {0} must be submitted before warehouse dispatch.").format(material_request)
		)
	if mr.material_request_type != "Material Transfer":
		frappe.throw(_("Material Request {0} is not Material Transfer.").format(material_request))
	return mr


def _append_se_items(se, items: list, from_wh: str, to_wh: str) -> None:
	for row in items or []:
		row = row or {}
		item_code = _cstr(row.get("item_code"))
		qty = _flt(row.get("qty"))
		if not item_code or qty <= 0:
			continue
		uom = _cstr(row.get("uom"))
		source_carton = _cstr(row.get("source_carton") or row.get("carton_id") or row.get("carton"))
		d = se.append("items", {})
		d.item_code = item_code
		d.qty = qty
		if uom:
			d.uom = uom
		d.s_warehouse = from_wh
		d.t_warehouse = to_wh
		if source_carton and hasattr(d, "source_carton"):
			d.source_carton = source_carton
		mr_item = _cstr(row.get("material_request_item"))
		if mr_item and hasattr(d, "material_request_item"):
			d.material_request_item = mr_item
		if _cstr(row.get("material_request")) and hasattr(d, "material_request"):
			d.material_request = _cstr(row.get("material_request"))


def _validate_mr_line_qty(material_request: str, items: list) -> None:
	"""Block append if cumulative SE + this append exceeds MR line qty (best effort on draft)."""
	mr = frappe.get_doc("Material Request", material_request)
	progress = {row["material_request_item"]: row for row in _mr_item_progress(mr)}
	# Sum qty in this append per mr item
	add: dict[str, float] = {}
	for row in items or []:
		mri = _cstr(row.get("material_request_item"))
		if not mri:
			from printechs_wms.api.stock_entry_material_request import resolve_mr_item_name

			mri = resolve_mr_item_name(material_request, _cstr(row.get("item_code"))) or ""
		if not mri:
			continue
		add[mri] = add.get(mri, 0.0) + _flt(row.get("qty"))

	for mri, q in add.items():
		p = progress.get(mri)
		if not p:
			continue
		pending = flt(p.get("pending_qty"))
		if q > pending + 1e-9:
			frappe.throw(
				_("Qty {0} exceeds pending {1} for item {2} on {3}").format(
					q, pending, p.get("item_code"), material_request
				)
			)


@frappe.whitelist(methods=["POST"])
def start_mr_dispatch_session(payload=None):
	"""
	Validate MR and return dispatch_ref. Does not create Stock Entry until first append.
	"""
	payload = _parse_json_if_str(payload, payload) if payload is not None else _payload()
	if not isinstance(payload, dict):
		frappe.throw(_("payload must be a JSON object"))

	material_request = _cstr(payload.get("material_request"))
	_validate_submitted_mr(material_request)
	dispatch_ref = _ensure_dispatch_ref(payload)

	existing = _load_draft_se(dispatch_ref)
	mr = frappe.get_doc("Material Request", material_request)
	from printechs_wms.api.wms_pick_list import ensure_pick_list_for_wms_dispatch

	from_wh = mr.set_from_warehouse
	pick_list_no = ensure_pick_list_for_wms_dispatch(
		material_request,
		from_warehouse=from_wh,
		pick_list=_cstr(payload.get("pick_list")) or None,
		payload=payload,
	)

	return {
		"ok": True,
		"version": API_VERSION,
		"dispatch_ref": dispatch_ref,
		"material_request": material_request,
		"pick_list_no": pick_list_no,
		"stock_entry_no": existing.name if existing else None,
		"docstatus": existing.docstatus if existing else None,
		"per_ordered": flt(mr.per_ordered),
		"status": mr.status,
		"items": _mr_item_progress(mr),
	}


@frappe.whitelist(methods=["POST"])
def append_mr_dispatch_carton(payload=None):
	"""
	Append picked lines (one destination carton) to Draft SE; WMS transfer-out per delta.
	Each line requires bin location + source carton; transfer_carton_id required on payload.
	"""
	payload = _parse_json_if_str(payload, payload) if payload is not None else _payload()
	if not isinstance(payload, dict):
		frappe.throw(_("payload must be a JSON object"))

	material_request = _cstr(payload.get("material_request"))
	_validate_submitted_mr(material_request)
	dispatch_ref = _ensure_dispatch_ref(payload)
	transfer_carton_id = _cstr(payload.get("transfer_carton_id"))
	if not transfer_carton_id:
		frappe.throw(_("transfer_carton_id is required for each carton append"))

	items = payload.get("items") or []
	if not items:
		frappe.throw(_("items cannot be empty"))

	validate_transfer_out_items(items, require_carton=True)
	company = _cstr(payload.get("company")) or frappe.db.get_value("Material Request", material_request, "company")
	from_wh = _resolve_warehouse(payload.get("from_warehouse"), payload.get("from_warehouse_code"))
	to_wh = _resolve_warehouse(payload.get("to_warehouse"), payload.get("to_warehouse_code"))
	receiving_wh = _cstr(payload.get("custom_receiving_warehouse"))
	_validate_mr_line_qty(material_request, items)
	validate_bin_locations_for_transfer(items, from_wh)

	existing = _load_draft_se(dispatch_ref)
	if existing and existing.docstatus == 1:
		return {
			"ok": True,
			"message": "Already submitted (idempotent)",
			"stock_entry_no": existing.name,
			"dispatch_ref": dispatch_ref,
			"docstatus": 1,
		}

	if existing:
		se = existing
	else:
		se = frappe.new_doc("Stock Entry")
		se.company = company
		se.posting_date = getdate(payload.get("posting_date") or nowdate())
		se.posting_time = payload.get("posting_time") or nowtime()
		se.set_posting_time = 1
		_set_if_exists(se, "custom_external_ref", dispatch_ref)
		se.remarks = _tag_remarks(_cstr(payload.get("remarks")), dispatch_ref)

	_append_se_items(se, items, from_wh, to_wh)
	from printechs_wms.api.wms_pick_list import ensure_pick_list_for_wms_dispatch, record_wms_picks_on_pick_list

	pl_no = ensure_pick_list_for_wms_dispatch(
		material_request,
		from_warehouse=from_wh,
		pick_list=_cstr(payload.get("pick_list")) or None,
		payload=payload,
	)
	if pl_no:
		payload = dict(payload)
		payload["pick_list"] = pl_no

	configure_mr_transfer_stock_entry(
		se,
		material_request=material_request,
		company=company,
		from_warehouse=from_wh,
		to_warehouse=to_wh,
		receiving_warehouse=receiving_wh,
		items=items,
		payload=payload,
	)
	if pl_no:
		record_wms_picks_on_pick_list(pl_no, items)

	if se.is_new():
		se.insert(ignore_permissions=True)
	else:
		se.save(ignore_permissions=True)

	if receiving_wh and frappe.db.has_column("Stock Entry", "custom_receiving_warehouse"):
		frappe.db.set_value(
			"Stock Entry", se.name, "custom_receiving_warehouse", receiving_wh, update_modified=False
		)

	carton_tag = f"[TC:{transfer_carton_id}]"
	remarks = _cstr(se.remarks)
	if carton_tag not in remarks:
		frappe.db.set_value("Stock Entry", se.name, "remarks", f"{remarks} {carton_tag}".strip(), update_modified=False)

	wms_result = apply_transfer_out(
		company=company,
		from_warehouse=from_wh,
		items=items,
		voucher_doctype="Stock Entry",
		voucher_name=se.name,
		external_ref=dispatch_ref,
		remarks=se.remarks,
		strict_location=True,
		material_request=material_request,
		allow_historical=True,
	)

	return {
		"ok": True,
		"version": API_VERSION,
		"message": "Appended carton to dispatch Stock Entry",
		"stock_entry_no": se.name,
		"dispatch_ref": dispatch_ref,
		"transfer_carton_id": transfer_carton_id,
		"docstatus": se.docstatus,
		"wms": wms_result,
	}


@frappe.whitelist(methods=["POST"])
def complete_mr_dispatch_session(payload=None):
	"""Submit Draft dispatch Stock Entry (auto-submit for pilot)."""
	payload = _parse_json_if_str(payload, payload) if payload is not None else _payload()
	if not isinstance(payload, dict):
		frappe.throw(_("payload must be a JSON object"))

	dispatch_ref = _ensure_dispatch_ref(payload)
	material_request = _cstr(payload.get("material_request"))
	submit_flag = _as_int(payload.get("submit") if payload.get("submit") is not None else 1, 1)

	se_doc = _load_draft_se(dispatch_ref)
	if not se_doc:
		frappe.throw(_("No Stock Entry found for dispatch_ref {0}").format(dispatch_ref))

	if not material_request and frappe.db.has_column("Stock Entry", "custom_material_request"):
		material_request = _cstr(frappe.db.get_value("Stock Entry", se_doc.name, "custom_material_request"))

	if se_doc.docstatus == 1:
		reconcile_stock_entry_transfer(se_doc.name)
		return {
			"ok": True,
			"message": "Already submitted",
			"stock_entry_no": se_doc.name,
			"dispatch_ref": dispatch_ref,
			"docstatus": 1,
		}

	if not se_doc.items:
		frappe.throw(_("Stock Entry has no items; append cartons before complete."))

	if material_request:
		_validate_submitted_mr(material_request)

	from printechs_wms.api.wms_pick_list import submit_pick_list_if_draft

	pl_name = (
		_cstr(payload.get("pick_list"))
		or _cstr(getattr(se_doc, "pick_list", None))
	)
	if pl_name:
		submit_pick_list_if_draft(pl_name)

	reconcile_stock_entry_transfer(se_doc.name)
	if se_doc.docstatus == 0:
		finalize_mr_transfer_stock_entry(se_doc.name)
	se_doc.reload()
	if submit_flag and se_doc.docstatus == 0:
		se_doc.submit()

	mr_status = None
	if material_request:
		mr_status = frappe.db.get_value("Material Request", material_request, ["status", "per_ordered"], as_dict=True)

	return {
		"ok": True,
		"version": API_VERSION,
		"message": "Dispatch session completed",
		"stock_entry_no": se_doc.name,
		"dispatch_ref": dispatch_ref,
		"docstatus": se_doc.docstatus,
		"submitted": se_doc.docstatus == 1,
		"material_request_status": mr_status,
	}

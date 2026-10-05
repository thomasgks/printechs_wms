# -*- coding: utf-8 -*-
"""WMS ↔ ERP Pick List integration (Material Transfer / MR)."""

from __future__ import annotations

import frappe
from frappe import _
from frappe.utils import cstr, flt

from printechs_wms.api.stock_entry_mr_transfer import (
	get_or_create_pick_list_for_material_request,
	resolve_pick_list_for_material_request,
)


def use_erp_pick_list(payload: dict | None = None) -> bool:
	"""
	Default: WMS pick path does NOT require ERP Pick List.

	Enable ERP PL sync when:
	  - site config wms_use_erp_pick_list = 1, or
	  - request payload use_erp_pick_list / sync_erp_pick_list = 1, or
	  - explicit pick_list name in payload.
	"""
	payload = payload or {}
	if cstr(payload.get("pick_list")).strip():
		return True
	for key in ("use_erp_pick_list", "sync_erp_pick_list"):
		val = payload.get(key)
		if val is not None and cstr(val).strip().lower() in ("1", "true", "yes"):
			return True
	try:
		return bool(frappe.conf.get("wms_use_erp_pick_list"))
	except Exception:
		return False


@frappe.whitelist()
def get_open_pick_lists_for_mr(material_request: str):
	"""Open or draft Pick Lists for WMS / ERP UI."""
	material_request = cstr(material_request).strip()
	if not material_request:
		frappe.throw(_("material_request is required"))

	headers = frappe.get_all(
		"Pick List",
		filters={
			"material_request": material_request,
			"docstatus": ["<", 2],
			"purpose": "Material Transfer",
		},
		fields=["name", "docstatus", "status", "company", "modified"],
		order_by="modified desc",
	)

	for h in headers:
		h["locations"] = frappe.get_all(
			"Pick List Item",
			filters={"parent": h.name},
			fields=[
				"name",
				"item_code",
				"warehouse",
				"qty",
				"stock_qty",
				"picked_qty",
				"transferred_qty",
				"material_request_item",
			],
			order_by="idx asc",
		)

	return {"ok": True, "material_request": material_request, "pick_lists": headers}


def ensure_pick_list_for_wms_dispatch(
	material_request: str,
	from_warehouse: str | None = None,
	pick_list: str | None = None,
	payload: dict | None = None,
) -> str | None:
	"""Link existing ERP Pick List only when enabled or planner created one."""
	payload = payload or {}
	explicit = cstr(pick_list or payload.get("pick_list")).strip()
	if explicit:
		return explicit

	pl = resolve_pick_list_for_material_request(material_request)
	if pl:
		return pl

	if not use_erp_pick_list(payload):
		return None

	return get_or_create_pick_list_for_material_request(
		material_request,
		from_warehouse=from_warehouse,
		auto_create=True,
		submit_on_create=False,
	)


def record_wms_picks_on_pick_list(pick_list: str, items: list) -> dict:
	"""
	Add picked qty on Pick List Item rows from WMS carton lines (by material_request_item).
	Draft Pick List only (docstatus=0).
	"""
	pick_list = cstr(pick_list).strip()
	if not pick_list or not items:
		return {"updated": False, "reason": "missing_args"}

	pl = frappe.get_doc("Pick List", pick_list)
	if pl.docstatus != 0:
		return {"updated": False, "reason": "pick_list_not_draft", "pick_list": pick_list}

	add_by_mri: dict[str, float] = {}
	for row in items or []:
		mri = cstr(row.get("material_request_item"))
		if not mri:
			continue
		add_by_mri[mri] = add_by_mri.get(mri, 0.0) + flt(row.get("qty"))

	if not add_by_mri:
		return {"updated": False, "reason": "no_material_request_items"}

	updated_rows = []
	for loc in pl.locations:
		mri = cstr(loc.material_request_item)
		if mri not in add_by_mri:
			continue
		cap = flt(loc.stock_qty or loc.qty)
		new_picked = flt(loc.picked_qty) + add_by_mri[mri]
		loc.picked_qty = min(new_picked, cap) if cap else new_picked
		updated_rows.append({"pick_list_item": loc.name, "picked_qty": loc.picked_qty})

	pl.flags.ignore_permissions = True
	pl.save()

	return {"updated": True, "pick_list": pick_list, "rows": updated_rows}


def submit_pick_list_if_draft(pick_list: str) -> dict:
	pick_list = cstr(pick_list).strip()
	if not pick_list:
		return {"submitted": False}
	pl = frappe.get_doc("Pick List", pick_list)
	if pl.docstatus != 0:
		return {"submitted": False, "pick_list": pick_list, "docstatus": pl.docstatus}
	for loc in pl.locations:
		if not flt(loc.picked_qty) and flt(loc.qty):
			loc.picked_qty = flt(loc.qty)
	pl.flags.ignore_permissions = True
	pl.submit()
	return {"submitted": True, "pick_list": pl.name}

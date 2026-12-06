# -*- coding: utf-8 -*-
"""Stock Entry header/line setup for WMS Material Request → in-transit transfer."""

from __future__ import annotations

import frappe
from frappe import _
from frappe.utils import cstr, flt

from printechs_wms.api.stock_entry_material_request import (
	HEADER_FIELD,
	apply_material_request_to_stock_entry,
	has_header_field,
)


def _set_if_exists(doc, fieldname: str, value) -> bool:
	try:
		if frappe.get_meta(doc.doctype).has_field(fieldname):
			doc.set(fieldname, value)
			return True
	except Exception:
		pass
	return False


def resolve_transit_warehouse(company: str) -> str | None:
	company = cstr(company).strip()
	if not company:
		return None
	name = frappe.db.get_value(
		"Warehouse",
		{"company": company, "warehouse_type": "Transit", "is_group": 0, "disabled": 0},
		"name",
		order_by="creation asc",
	)
	return name


def resolve_pick_list_for_material_request(
	material_request: str,
	explicit_pick_list: str | None = None,
) -> str | None:
	"""Return submitted Pick List for MR, if any."""
	pl = cstr(explicit_pick_list).strip()
	if pl:
		if frappe.db.exists("Pick List", pl):
			return pl
		frappe.throw(_("Pick List not found: {0}").format(pl))

	mr = cstr(material_request).strip()
	if not mr:
		return None

	rows = frappe.get_all(
		"Pick List",
		filters={
			"material_request": mr,
			"docstatus": 1,
			"purpose": "Material Transfer",
			"status": ["not in", ["Completed", "Cancelled"]],
		},
		fields=["name"],
		order_by="modified desc",
		limit_page_length=1,
	)
	return rows[0].name if rows else None


def get_or_create_pick_list_for_material_request(
	material_request: str,
	*,
	from_warehouse: str | None = None,
	auto_create: bool = True,
	submit_on_create: bool = False,
) -> str | None:
	"""
	Find open/submitted Pick List for MR, or create Draft from MR.

	WMS integration: prefer Draft PL + picked_qty from scans (submit_on_create=False).
	pick_list on Stock Entry must be set before SE submit.
	"""
	existing = resolve_pick_list_for_material_request(material_request)
	if existing:
		return existing

	if not auto_create:
		return None

	draft = frappe.db.get_value(
		"Pick List",
		{
			"material_request": material_request,
			"docstatus": 0,
			"purpose": "Material Transfer",
		},
		"name",
		order_by="modified desc",
	)
	if draft:
		return draft

	from erpnext.stock.doctype.material_request.material_request import create_pick_list

	mr = cstr(material_request).strip()
	pl = create_pick_list(mr)
	pl.material_request = mr
	pl.pick_manually = 1
	if from_warehouse:
		pl.parent_warehouse = from_warehouse
	if not pl.locations:
		return None

	pl.flags.ignore_permissions = True
	pl.insert()
	if submit_on_create:
		for loc in pl.locations:
			if not flt(loc.picked_qty):
				loc.picked_qty = flt(loc.qty)
		pl.submit()
	return pl.name


def _pick_list_item_map(pick_list: str) -> dict[str, str]:
	"""Map material_request_item (or item_code) → Pick List Item row name."""
	out: dict[str, str] = {}
	for row in frappe.get_all(
		"Pick List Item",
		filters={"parent": pick_list},
		fields=["name", "material_request_item", "item_code"],
	):
		mri = cstr(row.get("material_request_item"))
		if mri:
			out[f"mri:{mri}"] = row.name
		code = cstr(row.get("item_code"))
		if code and f"item:{code}" not in out:
			out[f"item:{code}"] = row.name
	return out


def apply_pick_list_to_stock_entry(stock_entry_doc, pick_list: str | None) -> dict:
	"""Set Stock Entry.pick_list and line pick_list_item when Pick List exists."""
	if not pick_list:
		return {"updated": False, "reason": "no_pick_list"}

	if not frappe.db.exists("Pick List", pick_list):
		return {"updated": False, "reason": "pick_list_missing"}

	if not frappe.get_meta(stock_entry_doc.doctype).has_field("pick_list"):
		return {"updated": False, "reason": "field_missing"}

	stock_entry_doc.pick_list = pick_list
	pl_map = _pick_list_item_map(pick_list)
	linked = 0
	for line in stock_entry_doc.items or []:
		if cstr(getattr(line, "pick_list_item", None)):
			continue
		mri = cstr(getattr(line, "material_request_item", None))
		code = cstr(getattr(line, "item_code", None))
		pli = pl_map.get(f"mri:{mri}") if mri else None
		if not pli and code:
			pli = pl_map.get(f"item:{code}")
		if pli and hasattr(line, "pick_list_item"):
			line.pick_list_item = pli
			linked += 1

	return {"updated": True, "pick_list": pick_list, "lines_linked": linked}


def configure_mr_transfer_stock_entry(
	stock_entry_doc,
	*,
	material_request: str,
	company: str,
	from_warehouse: str,
	to_warehouse: str | None = None,
	receiving_warehouse: str | None = None,
	items=None,
	payload: dict | None = None,
) -> dict:
	"""
	Fill ERPNext Stock Entry fields for WMS MR dispatch (in-transit).

	Pick List: set only when a submitted Pick List exists for this MR (or pick_list in payload).
	WMS floor flow does not create Pick List — create/link one in ERP if you need that field filled.
	"""
	payload = payload or {}
	material_request = cstr(material_request).strip()
	from_warehouse = cstr(from_warehouse).strip()
	to_warehouse = cstr(to_warehouse or payload.get("to_warehouse")).strip()
	receiving_warehouse = cstr(
		receiving_warehouse or payload.get("custom_receiving_warehouse")
	).strip()

	if not to_warehouse:
		to_warehouse = cstr(resolve_transit_warehouse(company)) or ""

	if stock_entry_doc.stock_entry_type in (None, "") and hasattr(stock_entry_doc, "stock_entry_type"):
		stock_entry_doc.stock_entry_type = "Material Transfer"

	_set_if_exists(stock_entry_doc, "from_warehouse", from_warehouse)
	if to_warehouse:
		_set_if_exists(stock_entry_doc, "to_warehouse", to_warehouse)
	_set_if_exists(stock_entry_doc, "add_to_transit", 1)
	if receiving_warehouse:
		_set_if_exists(stock_entry_doc, "custom_receiving_warehouse", receiving_warehouse)

	picker = cstr(payload.get("custom_picker_code") or payload.get("picker_code"))
	if picker:
		_set_if_exists(stock_entry_doc, "custom_picker_code", picker)

	mr_link = apply_material_request_to_stock_entry(stock_entry_doc, material_request, items)

	from printechs_wms.api.wms_pick_list import use_erp_pick_list

	explicit_pl = cstr(payload.get("pick_list")) or None
	pick_list = resolve_pick_list_for_material_request(material_request, explicit_pl)
	if not pick_list and use_erp_pick_list(payload):
		pick_list = get_or_create_pick_list_for_material_request(
			material_request,
			from_warehouse=from_warehouse,
			auto_create=True,
			submit_on_create=False,
		)
	pl_link = apply_pick_list_to_stock_entry(stock_entry_doc, pick_list)

	return {
		"material_request": mr_link,
		"pick_list": pl_link,
		"from_warehouse": from_warehouse,
		"to_warehouse": to_warehouse,
		"custom_receiving_warehouse": receiving_warehouse or None,
	}


def finalize_mr_transfer_stock_entry(stock_entry_name: str) -> dict:
	"""Before submit: missing values, MR header, optional Pick List link."""
	se = frappe.get_doc("Stock Entry", stock_entry_name)
	if hasattr(se, "set_missing_values"):
		se.set_missing_values()

	mr = cstr(getattr(se, HEADER_FIELD, None)) if has_header_field() else ""
	if not mr:
		from printechs_wms.api.stock_entry_material_request import infer_material_request_from_lines

		mr = infer_material_request_from_lines(se.name)

	if mr:
		apply_material_request_to_stock_entry(se, mr, None)
		from printechs_wms.api.wms_pick_list import use_erp_pick_list

		pl_name = resolve_pick_list_for_material_request(mr)
		if not pl_name and use_erp_pick_list({}):
			pl_name = get_or_create_pick_list_for_material_request(
				mr,
				from_warehouse=cstr(getattr(se, "from_warehouse", None)),
				auto_create=True,
				submit_on_create=False,
			)
		apply_pick_list_to_stock_entry(se, pl_name)

	se.save(ignore_permissions=True)
	return {
		"stock_entry_no": se.name,
		"pick_list": cstr(getattr(se, "pick_list", None)) or None,
		"material_request": mr or None,
	}


@frappe.whitelist()
def backfill_stock_entry_mr_transfer_links(stock_entry_no: str, pick_list: str | None = None):
	"""Fix header/links on an existing Stock Entry (e.g. missing Pick List)."""
	if not stock_entry_no or not frappe.db.exists("Stock Entry", stock_entry_no):
		frappe.throw(_("Stock Entry not found"))

	se = frappe.get_doc("Stock Entry", stock_entry_no)
	mr = cstr(getattr(se, HEADER_FIELD, None)) if has_header_field() else ""
	if not mr:
		from printechs_wms.api.stock_entry_material_request import infer_material_request_from_lines

		mr = infer_material_request_from_lines(se.name)

	pl_name = pick_list
	if not pl_name and mr:
		pl_name = resolve_pick_list_for_material_request(mr) or get_or_create_pick_list_for_material_request(
			mr,
			from_warehouse=cstr(getattr(se, "from_warehouse", None)),
			auto_create=se.docstatus == 0,
		)

	if pl_name:
		apply_pick_list_to_stock_entry(se, pl_name)

	if mr:
		apply_material_request_to_stock_entry(se, mr, None)

	if se.docstatus == 0:
		se.save(ignore_permissions=True)
		pick_list_val = cstr(getattr(se, "pick_list", None)) or None
	else:
		pick_list_val = cstr(frappe.db.get_value("Stock Entry", se.name, "pick_list"))
		if pl_name and pick_list_val != pl_name:
			frappe.db.set_value("Stock Entry", se.name, "pick_list", pl_name, update_modified=False)
			pick_list_val = pl_name
		if pl_name:
			pl_map = _pick_list_item_map(pl_name)
			for line in se.items:
				if not line.name:
					continue
				mri = cstr(getattr(line, "material_request_item", None))
				code = cstr(getattr(line, "item_code", None))
				pli = pl_map.get(f"mri:{mri}") if mri else None
				if not pli and code:
					pli = pl_map.get(f"item:{code}")
				if pli:
					frappe.db.set_value(
						"Stock Entry Detail",
						line.name,
						"pick_list_item",
						pli,
						update_modified=False,
					)
		frappe.db.commit()

	return {
		"ok": True,
		"stock_entry_no": se.name,
		"material_request": mr,
		"pick_list": pick_list_val,
		"note": "Submitted Stock Entries cannot change pick_list via save(); used db.set_value when needed.",
	}

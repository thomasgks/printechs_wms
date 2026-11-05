# -*- coding: utf-8 -*-
"""Shared WMS Transfer Order validation (ERPNext submit/save). Does not alter wms_sync APIs."""

from __future__ import annotations

from collections import defaultdict

import frappe
from frappe import _
from frappe.utils import cint, flt, cstr


def aggregate_asn_shipped_qty(asn_name: str) -> dict[str, float]:
	"""Sum shipped_qty per item_code on a submitted WMS ASN."""
	if not asn_name:
		return {}
	child_field = _asn_items_fieldname()
	rows = frappe.get_all(
		"WMS ASN Item",
		filters={
			"parenttype": "WMS ASN",
			"parent": asn_name,
			"parentfield": child_field,
		},
		fields=["item_code", "shipped_qty"],
	)
	totals: dict[str, float] = defaultdict(float)
	for r in rows:
		item = cstr(r.get("item_code")).strip()
		if not item:
			continue
		totals[item] += flt(r.get("shipped_qty"))
	return dict(totals)


def aggregate_to_showroom_qty(doc) -> dict[str, float]:
	"""Sum allocated_qty per item_code (showroom lines only)."""
	totals: dict[str, float] = defaultdict(float)
	for row in doc.get("items") or []:
		item = cstr(row.get("item_code")).strip()
		if not item:
			continue
		totals[item] += flt(row.get("allocated_qty"))
	return dict(totals)


def _asn_items_fieldname() -> str:
	from printechs_wms.api.wms_sync import _get_child_table_fieldname

	fn = _get_child_table_fieldname("WMS ASN", "WMS ASN Item")
	return fn or "items"


def shipment_identity_for_asn(asn_name: str) -> tuple[str, str] | None:
	"""Business key used for one-TO-per-shipment: shipment_number, else purchase_order."""
	asn_name = cstr(asn_name).strip()
	if not asn_name or not frappe.db.exists("WMS ASN", asn_name):
		return None
	row = frappe.db.get_value(
		"WMS ASN",
		asn_name,
		["shipment_number", "purchase_order"],
		as_dict=True,
	) or {}
	ship = cstr(row.get("shipment_number")).strip()
	if ship:
		return ("shipment_number", ship)
	po = cstr(row.get("purchase_order")).strip()
	if po:
		return ("purchase_order", po)
	return ("name", asn_name)


def find_active_transfer_order_for_asn(
	asn_ref: str,
	*,
	exclude_name: str | None = None,
) -> str | None:
	"""
	Resolve WMS ASN from name or business shipment_number, then find active TO (docstatus < 2).
	"""
	from printechs_wms.api.transfer_order_import import _resolve_wms_asn_name

	asn_ref = cstr(asn_ref).strip()
	if not asn_ref:
		return None
	asn_name = _resolve_wms_asn_name(asn_ref)
	if not asn_name:
		return None
	return find_active_transfer_order_for_wms_asn(asn_name, exclude_name=exclude_name)


def find_active_transfer_order_for_wms_asn(
	asn_name: str,
	*,
	exclude_name: str | None = None,
) -> str | None:
	"""One TO per WMS ASN link and per business shipment_number / PO."""
	asn_name = cstr(asn_name).strip()
	if not asn_name:
		return None
	exclude_name = cstr(exclude_name or "").strip()

	dup = frappe.db.get_value(
		"WMS Transfer Order",
		{
			"asn": asn_name,
			"name": ["!=", exclude_name] if exclude_name else ["!=", ""],
			"docstatus": ["<", 2],
		},
		"name",
		order_by="modified desc",
	)
	if dup:
		return dup

	identity = shipment_identity_for_asn(asn_name)
	if not identity or identity[0] == "name":
		return None
	field, value = identity
	rows = frappe.db.sql(
		f"""
		SELECT t.name
		FROM `tabWMS Transfer Order` t
		INNER JOIN `tabWMS ASN` a ON a.name = t.asn
		WHERE t.docstatus < 2
		  AND (%s = '' OR t.name != %s)
		  AND a.`{field}` = %s
		ORDER BY t.modified DESC
		LIMIT 1
		""",
		(exclude_name, exclude_name, value),
		as_dict=True,
	)
	return rows[0].name if rows else None


def find_active_transfer_order_by_to_number(
	to_number: str,
	*,
	exclude_name: str | None = None,
) -> str | None:
	"""One active TO per TO Number (to_title)."""
	to_number = cstr(to_number).strip()
	if not to_number:
		return None
	filters: dict = {
		"to_title": to_number,
		"docstatus": ["<", 2],
	}
	if exclude_name:
		filters["name"] = ["!=", exclude_name]
	return frappe.db.get_value(
		"WMS Transfer Order",
		filters,
		"name",
		order_by="modified desc",
	)


def validate_transfer_order(doc, for_submit: bool = False) -> None:
	"""Enforce shipment link, 1:1 TO, and showroom vs shipped qty rules."""
	to_number = cstr(doc.get("to_title")).strip()
	if to_number:
		dup_to = find_active_transfer_order_by_to_number(to_number, exclude_name=doc.name)
		if dup_to:
			frappe.throw(
				_(
					"TO Number {0} is already used on Transfer Order {1}. "
					"Each TO Number must be unique."
				).format(to_number, dup_to)
			)

	asn_name = cstr(doc.get("asn")).strip()
	if not asn_name:
		if for_submit or cint(doc.docstatus) == 1:
			frappe.throw(_("Shipment Number is required before submit."))
		return

	if not frappe.db.exists("WMS ASN", asn_name):
		frappe.throw(_("Shipment {0} was not found.").format(asn_name))

	asn_status = frappe.db.get_value("WMS ASN", asn_name, "docstatus")
	if for_submit or cint(doc.docstatus) == 1:
		if cint(asn_status) != 1:
			frappe.throw(
				_("Shipment {0} must be submitted before this Transfer Order can be submitted.").format(
					asn_name
				)
			)

	# One TO per WMS ASN / business shipment number (draft or submitted; ignore cancelled)
	dup = find_active_transfer_order_for_wms_asn(asn_name, exclude_name=doc.name)
	if dup:
		identity = shipment_identity_for_asn(asn_name)
		key_hint = identity[1] if identity else asn_name
		frappe.throw(
			_(
				"Transfer Order {0} already exists for this Shipment ({1}). "
				"Only one Transfer Order per Shipment Number is allowed."
			).format(dup, key_hint)
		)

	shipped = aggregate_asn_shipped_qty(asn_name)
	if not shipped:
		if for_submit:
			frappe.throw(_("Shipment {0} has no item lines with shipped quantity.").format(asn_name))
		return

	showroom = aggregate_to_showroom_qty(doc)
	to_items = set(showroom.keys())

	# Every shipment item must appear on the TO (may have zero showroom qty)
	missing = sorted(set(shipped.keys()) - to_items)
	if missing and for_submit:
		preview = ", ".join(missing[:8])
		more = f" (+{len(missing) - 8} more)" if len(missing) > 8 else ""
		frappe.throw(
			_("All Shipment items must be on the Transfer Order. Missing: {0}{1}. Use 'Load from Shipment'.").format(
				preview, more
			)
		)

	extra = sorted(to_items - set(shipped.keys()))
	if extra:
		frappe.throw(
			_("Item(s) not on this Shipment: {0}").format(", ".join(extra[:10]))
		)

	for item, ship_qty in shipped.items():
		alloc = flt(showroom.get(item))
		if alloc > ship_qty + 1e-9:
			frappe.throw(
				_("Item {0}: showroom total {1} exceeds Shipment shipped qty {2}.").format(
					item, alloc, ship_qty
				)
			)

	# Sync remarks = shipment qty on each line for desktop/excel compatibility
	for row in doc.get("items") or []:
		item = cstr(row.get("item_code")).strip()
		if item in shipped:
			row.remarks = _fmt_qty(shipped[item])

	doc.total_allocated_qty = sum(flt(r.allocated_qty) for r in (doc.get("items") or []))
	doc.items_count = len({cstr(r.item_code).strip() for r in (doc.get("items") or []) if cstr(r.item_code).strip()})


def _fmt_qty(qty: float) -> str:
	q = flt(qty)
	if q == int(q):
		return cstr(int(q))
	return cstr(q)


def ensure_to_items_cover_asn(doc, asn_name: str) -> None:
	"""Add zero-qty placeholder lines for each shipment item × known store (optional)."""
	shipped = aggregate_asn_shipped_qty(asn_name)
	stores = sorted({cstr(r.store).strip() for r in (doc.get("items") or []) if cstr(r.store).strip()})
	existing = {(cstr(r.item_code).strip(), cstr(r.store).strip()) for r in (doc.get("items") or [])}

	for item in sorted(shipped.keys()):
		if stores:
			for store in stores:
				if (item, store) not in existing:
					doc.append(
						"items",
						{
							"item_code": item,
							"store": store,
							"allocated_qty": 0,
							"remarks": _fmt_qty(shipped[item]),
						},
					)
					existing.add((item, store))
		else:
			if not any(cstr(r.item_code).strip() == item for r in (doc.get("items") or [])):
				doc.append(
					"items",
					{
						"item_code": item,
						"store": "",
						"allocated_qty": 0,
						"remarks": _fmt_qty(shipped[item]),
					},
				)

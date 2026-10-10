# -*- coding: utf-8 -*-
"""ERPNext-only helpers for Transfer Order showroom matrix (not used by desktop wms_sync)."""

from __future__ import annotations

from collections import defaultdict

import frappe
from frappe.utils import cint, flt, cstr

from printechs_wms.api.transfer_order_validation import (
	aggregate_asn_shipped_qty,
	ensure_to_items_cover_asn,
	_fmt_qty,
)


@frappe.whitelist()
def get_showroom_columns(transfer_order: str | None = None) -> dict:
	"""Distinct store names for matrix columns."""
	stores: set[str] = set()
	if transfer_order:
		for row in frappe.get_all(
			"WMS Transfer Order Item",
			filters={"parent": transfer_order},
			fields=["store"],
		):
			s = cstr(row.get("store")).strip()
			if s:
				stores.add(s)

	if not stores:
		for row in frappe.db.sql(
			"""
			SELECT DISTINCT store
			FROM `tabWMS Transfer Order Item`
			WHERE store IS NOT NULL AND store != ''
			ORDER BY store
			LIMIT 200
			"""
		):
			stores.add(cstr(row[0]).strip())

	return {"ok": True, "stores": sorted(stores)}


@frappe.whitelist()
def get_transfer_order_matrix(transfer_order: str) -> dict:
	"""Pivot TO lines + shipment qty + computed putaway remainder."""
	if not transfer_order or not frappe.db.exists("WMS Transfer Order", transfer_order):
		return {"ok": False, "message": "Transfer Order not found"}

	doc = frappe.get_doc("WMS Transfer Order", transfer_order)
	asn_name = cstr(doc.asn).strip()
	shipped = aggregate_asn_shipped_qty(asn_name) if asn_name else {}

	stores_res = get_showroom_columns(transfer_order)
	stores = stores_res.get("stores") or []

	qty_map: dict[tuple[str, str], float] = defaultdict(float)
	remarks_map: dict[str, str] = {}
	for row in doc.get("items") or []:
		item = cstr(row.get("item_code")).strip()
		store = cstr(row.get("store")).strip()
		if not item:
			continue
		if row.get("remarks"):
			remarks_map[item] = cstr(row.get("remarks"))
		if store:
			qty_map[(item, store)] += flt(row.get("allocated_qty"))

	items = sorted(set(shipped.keys()) | {k[0] for k in qty_map})
	rows = []
	for item in items:
		ship_qty = flt(shipped.get(item))
		store_qtys = {s: flt(qty_map.get((item, s))) for s in stores}
		showroom_sum = sum(store_qtys.values())
		putaway = ship_qty - showroom_sum
		rows.append(
			{
				"item_code": item,
				"shipment_qty": ship_qty,
				"remarks": remarks_map.get(item) or (_fmt_qty(ship_qty) if ship_qty else ""),
				"store_qtys": store_qtys,
				"showroom_sum": showroom_sum,
				"putaway": putaway,
				"ok": putaway >= -1e-9,
			}
		)

	return {
		"ok": True,
		"asn": asn_name,
		"stores": stores,
		"rows": rows,
		"can_submit": all(r["ok"] for r in rows) and bool(asn_name),
	}


@frappe.whitelist()
def load_transfer_order_from_shipment(transfer_order: str) -> dict:
	"""Replace TO lines with all shipment items; showrooms start at 0 qty."""
	doc = frappe.get_doc("WMS Transfer Order", transfer_order)
	asn_name = cstr(doc.asn).strip()
	if not asn_name:
		frappe.throw("Link a Shipment before loading items.")

	if cint(frappe.db.get_value("WMS ASN", asn_name, "docstatus")) != 1:
		frappe.throw("Shipment must be submitted before loading the Transfer Order.")

	shipped = aggregate_asn_shipped_qty(asn_name)
	if not shipped:
		frappe.throw("Shipment has no shipped quantities.")

	stores = get_showroom_columns(transfer_order).get("stores") or []

	doc.items = []
	if stores:
		for item in sorted(shipped.keys()):
			for store in stores:
				doc.append(
					"items",
					{
						"item_code": item,
						"store": store,
						"allocated_qty": 0,
						"remarks": _fmt_qty(shipped[item]),
					},
				)
	else:
		for item in sorted(shipped.keys()):
			doc.append(
				"items",
				{
					"item_code": item,
					"store": "",
					"allocated_qty": 0,
					"remarks": _fmt_qty(shipped[item]),
				},
			)

	doc.flags.ignore_validate = True
	doc.save(ignore_permissions=True)
	frappe.db.commit()

	return get_transfer_order_matrix(transfer_order)


@frappe.whitelist()
def distribute_showrooms_evenly(transfer_order: str) -> dict:
	"""Split each item's shipment qty evenly across all showroom columns (integer-ish)."""
	doc = frappe.get_doc("WMS Transfer Order", transfer_order)
	asn_name = cstr(doc.asn).strip()
	shipped = aggregate_asn_shipped_qty(asn_name)
	stores = get_showroom_columns(transfer_order).get("stores") or []
	if not stores:
		frappe.throw("No showroom columns found. Import a TO Excel or add store allocation lines first.")

	ensure_to_items_cover_asn(doc, asn_name)

	n = len(stores)
	for item, total in shipped.items():
		total = flt(total)
		base = int(total // n) if n else 0
		remainder = int(round(total - base * n))
		for idx, store in enumerate(stores):
			qty = base + (1 if idx < remainder else 0)
			found = False
			for row in doc.items:
				if cstr(row.item_code).strip() == item and cstr(row.store).strip() == store:
					row.allocated_qty = qty
					row.remarks = _fmt_qty(total)
					found = True
					break
			if not found:
				doc.append(
					"items",
					{
						"item_code": item,
						"store": store,
						"allocated_qty": qty,
						"remarks": _fmt_qty(total),
					},
				)

	doc.flags.ignore_validate = True
	doc.save(ignore_permissions=True)
	frappe.db.commit()
	return get_transfer_order_matrix(transfer_order)


@frappe.whitelist()
def update_matrix_cell(transfer_order: str, item_code: str, store: str, qty) -> dict:
	"""Upsert one showroom qty from the ERP matrix."""
	doc = frappe.get_doc("WMS Transfer Order", transfer_order)
	item_code = cstr(item_code).strip()
	store = cstr(store).strip()
	qty = flt(qty)

	if doc.docstatus != 0:
		frappe.throw("Cannot edit matrix after submit.")

	for row in doc.items:
		if cstr(row.item_code).strip() == item_code and cstr(row.store).strip() == store:
			if qty <= 0:
				doc.items.remove(row)
			else:
				row.allocated_qty = qty
			doc.flags.ignore_validate = True
			doc.save(ignore_permissions=True)
			frappe.db.commit()
			return get_transfer_order_matrix(transfer_order)

	if qty > 0:
		asn_name = cstr(doc.asn).strip()
		shipped = aggregate_asn_shipped_qty(asn_name)
		doc.append(
			"items",
			{
				"item_code": item_code,
				"store": store,
				"allocated_qty": qty,
				"remarks": _fmt_qty(shipped.get(item_code)),
			},
		)
		doc.flags.ignore_validate = True
		doc.save(ignore_permissions=True)
		frappe.db.commit()

	return get_transfer_order_matrix(transfer_order)

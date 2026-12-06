# Internal diagnose — bench execute printechs_wms.api._test_se_picklist_diagnose.run
from __future__ import annotations

import frappe
from frappe.utils import cstr

from printechs_wms.api.stock_entry_mr_transfer import resolve_pick_list_for_material_request


def run(stock_entry_no: str = "MAT-STE-2026-22014", material_request: str = "MR-2026-05038"):
	out = {"stock_entry_no": stock_entry_no, "material_request": material_request}

	se = frappe.db.get_value(
		"Stock Entry",
		stock_entry_no,
		[
			"name",
			"docstatus",
			"pick_list",
			"custom_material_request",
			"from_warehouse",
			"to_warehouse",
			"custom_receiving_warehouse",
			"add_to_transit",
		],
		as_dict=True,
	)
	out["stock_entry"] = se

	out["lines"] = frappe.db.sql(
		"""
		SELECT item_code, qty, material_request, material_request_item, pick_list_item
		FROM `tabStock Entry Detail` WHERE parent = %s LIMIT 10
		""",
		stock_entry_no,
		as_dict=True,
	)

	out["pick_lists_for_mr"] = frappe.get_all(
		"Pick List",
		filters={"material_request": material_request},
		fields=["name", "status", "docstatus", "purpose"],
	)

	out["resolved_pick_list"] = resolve_pick_list_for_material_request(material_request)

	print(frappe.as_json(out, indent=2))
	return out


def try_create_pl(mr: str = "MR-2026-05038"):
	from erpnext.stock.doctype.material_request.material_request import create_pick_list

	pl = create_pick_list(mr)
	pl.material_request = mr
	pl.pick_manually = 1
	pl.flags.ignore_permissions = True
	pl.insert()
	for loc in pl.locations:
		loc.picked_qty = loc.qty
	pl.submit()
	result = {"pick_list": pl.name, "locations": len(pl.locations)}
	print(frappe.as_json(result, indent=2))
	return result


def force_set_pick_list(stock_entry_no: str = "MAT-STE-2026-22014", pick_list: str = "STO-PICK-2026-00001"):
	frappe.db.set_value("Stock Entry", stock_entry_no, "pick_list", pick_list, update_modified=False)
	frappe.db.commit()
	val = frappe.db.get_value("Stock Entry", stock_entry_no, "pick_list")
	print({"pick_list": val})
	return val


def test_configure_before_submit(mr: str = "MR-2026-05038"):
	"""Simulate WMS dispatch header setup on a new draft SE."""
	from printechs_wms.api.stock_entry_mr_transfer import configure_mr_transfer_stock_entry, finalize_mr_transfer_stock_entry

	company = frappe.db.get_value("Material Request", mr, "company")
	from_wh = frappe.db.get_value("Material Request", mr, "set_from_warehouse")
	mr_doc = frappe.get_doc("Material Request", mr)
	item = mr_doc.items[0]
	items = [
		{
			"item_code": item.item_code,
			"qty": 1,
			"material_request_item": item.name,
			"bin_location": "TEST",
			"source_carton": "TEST-CARTON",
		}
	]

	se = frappe.new_doc("Stock Entry")
	se.company = company
	cfg = configure_mr_transfer_stock_entry(
		se,
		material_request=mr,
		company=company,
		from_warehouse=from_wh,
		receiving_warehouse=item.warehouse or mr_doc.set_warehouse,
		items=items,
		payload={},
	)
	out = {"configure": cfg, "pick_list_on_doc": cstr(getattr(se, "pick_list", None))}
	print(frappe.as_json(out, indent=2))
	return out

from __future__ import annotations

import frappe
from frappe.utils import flt

from printechs_wms.api.sync_pull_filters import (
	MR_TERMINAL_STATUSES,
	apply_docstatus_submitted_only,
	exclude_terminal_statuses,
	truthy,
)


def _warehouse_code(warehouse_name: str | None) -> str | None:
	if not warehouse_name:
		return None
	if frappe.db.has_column("Warehouse", "code"):
		code = frappe.db.get_value("Warehouse", warehouse_name, "code")
		if code:
			return code
	return warehouse_name


def _mr_item_progress(mr_doc) -> list[dict]:
	"""Per-line requested / transferred (ordered) / pending qty (read-only, no MR save)."""
	mr_items = [d.name for d in mr_doc.items or []]
	ordered_map = mr_doc.get_mr_items_ordered_qty(mr_items) if mr_items else {}
	out = []
	for it in mr_doc.items or []:
		requested = flt(it.stock_qty or it.qty)
		transferred = flt(ordered_map.get(it.name) or it.ordered_qty)
		out.append(
			{
				"material_request_item": it.name,
				"item_code": it.item_code,
				"item_name": it.item_name,
				"uom": it.uom,
				"requested_qty": flt(it.qty),
				"stock_qty": requested,
				"transferred_qty": transferred,
				"pending_qty": max(0.0, requested - transferred),
			}
		)
	return out


def _status_display(mr_status: str, material_request_type: str) -> str:
	if material_request_type == "Material Transfer" and mr_status == "Partially Received":
		return "Partially Transferred"
	return mr_status or ""


@frappe.whitelist()
def get_material_transfer_requests(
	from_warehouse: str = "Main Warehouse - MAATC",
	material_request_type: str = "Material Transfer",
	status: str | None = None,
	docstatus: str | int = 1,
	include_items: str | int = 1,
	limit: str | int = 200,
	exclude_completed: str | int = 1,
	include_completed: str | int = 0,
	exclude_completed_lines: str | int = 0,
	modified_after: str | None = None,
):
	"""
	WMS pull: submitted Material Transfer MRs from main warehouse.

	Defaults: docstatus=1, exclude Transferred/Stopped/Cancelled.
	"""
	include_items_bool = truthy(include_items)
	limit_n = int(limit) if str(limit).strip().isdigit() else 200

	filters = {
		"material_request_type": material_request_type,
		"set_from_warehouse": from_warehouse,
	}
	apply_docstatus_submitted_only(filters, docstatus_param=docstatus)
	exclude_terminal_statuses(
		filters,
		doctype="Material Request",
		terminal_statuses=MR_TERMINAL_STATUSES,
		exclude_completed=truthy(exclude_completed),
		include_completed=truthy(include_completed),
	)
	if status:
		filters["status"] = status
	if modified_after:
		filters["modified"] = (">", modified_after)

	has_from_code_field = frappe.db.has_column("Material Request", "from_warehouse_code")

	header_fields = [
		"name",
		"company",
		"transaction_date",
		"schedule_date",
		"status",
		"per_ordered",
		"owner",
		"set_from_warehouse",
		"set_warehouse",
		"material_request_type",
		"docstatus",
		"modified",
	]
	if has_from_code_field:
		header_fields.append("from_warehouse_code")

	mr_list = frappe.get_all(
		"Material Request",
		filters=filters,
		fields=header_fields,
		order_by="modified desc",
		limit_page_length=limit_n,
	)

	if not mr_list:
		return {"ok": True, "count": 0, "filters_used": filters, "data": []}

	wh_names = set()
	for mr in mr_list:
		if mr.get("set_from_warehouse"):
			wh_names.add(mr["set_from_warehouse"])
		if mr.get("set_warehouse"):
			wh_names.add(mr["set_warehouse"])

	wh_map: dict[str, str] = {}
	if wh_names:
		wh_fields = ["name"]
		if frappe.db.has_column("Warehouse", "code"):
			wh_fields.append("code")
		for r in frappe.get_all("Warehouse", filters={"name": ["in", list(wh_names)]}, fields=wh_fields):
			wh_map[r["name"]] = r.get("code") or r["name"]

	data = []
	omit_zero_lines = truthy(exclude_completed_lines)

	for mr in mr_list:
		from_wh_name = mr.get("set_from_warehouse")
		to_wh_name = mr.get("set_warehouse")
		from_code = mr.get("from_warehouse_code") if has_from_code_field else None
		if not from_code:
			from_code = wh_map.get(from_wh_name) or _warehouse_code(from_wh_name)
		to_code = wh_map.get(to_wh_name) or _warehouse_code(to_wh_name)

		items_out = []
		total_requested_qty = 0.0
		total_pending_qty = 0.0
		items_count = 0

		if include_items_bool:
			doc = frappe.get_doc("Material Request", mr["name"])
			for row in _mr_item_progress(doc):
				if omit_zero_lines and flt(row.get("pending_qty")) <= 0:
					continue
				line_target_wh = None
				for it in doc.items:
					if it.name == row["material_request_item"]:
						line_target_wh = it.warehouse or to_wh_name
						break
				line_target_code = wh_map.get(line_target_wh) or _warehouse_code(line_target_wh)
				items_out.append(
					{
						**row,
						"required_by": doc.schedule_date,
						"target_warehouse_name": line_target_wh,
						"target_warehouse_code": line_target_code,
					}
				)
				total_requested_qty += flt(row.get("stock_qty"))
				total_pending_qty += flt(row.get("pending_qty"))
				items_count += 1
		else:
			items_count = frappe.db.count("Material Request Item", {"parent": mr["name"]})

		data.append(
			{
				"material_request_no": mr["name"],
				"docstatus": mr.get("docstatus"),
				"status": mr.get("status"),
				"status_display": _status_display(mr.get("status"), mr.get("material_request_type")),
				"per_ordered": flt(mr.get("per_ordered")),
				"material_request_type": mr.get("material_request_type"),
				"company": mr.get("company"),
				"requested_by": mr.get("owner"),
				"requested_date": mr.get("transaction_date"),
				"required_date": mr.get("schedule_date"),
				"from_warehouse_name": from_wh_name,
				"from_warehouse_code": from_code,
				"to_warehouse_name": to_wh_name,
				"to_warehouse_code": to_code,
				"total_requested_qty": total_requested_qty,
				"total_pending_qty": total_pending_qty,
				"items_count": items_count,
				"items": items_out if include_items_bool else None,
			}
		)

	return {"ok": True, "count": len(data), "filters_used": filters, "data": data}


@frappe.whitelist()
def get_stock_entries_for_material_request(material_request: str, include_draft: int = 0):
	"""List Stock Entries linked to an MR (dispatch + in-transit)."""
	if not material_request:
		frappe.throw("material_request is required")
	if not frappe.db.exists("Material Request", material_request):
		frappe.throw(f"Material Request not found: {material_request}")

	ds_filter = [0, 1] if truthy(include_draft) else [1]
	header_field = "custom_material_request"
	has_header = frappe.db.has_column("Stock Entry", header_field)

	seen = set()
	rows = []

	se_fields = ["name", "docstatus", "stock_entry_type", "posting_date", "modified"]
	if frappe.db.has_column("Stock Entry", "custom_external_ref"):
		se_fields.append("custom_external_ref")

	if has_header:
		for se in frappe.get_all(
			"Stock Entry",
			filters={header_field: material_request, "docstatus": ["in", ds_filter]},
			fields=se_fields,
			order_by="modified desc",
		):
			seen.add(se.name)
			rows.append(se)

	ext_col = ", se.custom_external_ref" if frappe.db.has_column("Stock Entry", "custom_external_ref") else ""
	for se in frappe.db.sql(
		f"""
		SELECT DISTINCT se.name, se.docstatus, se.stock_entry_type, se.posting_date, se.modified
		{ext_col}
		FROM `tabStock Entry` se
		INNER JOIN `tabStock Entry Detail` sed ON sed.parent = se.name
		WHERE sed.material_request = %s AND se.docstatus IN ({",".join(str(x) for x in ds_filter)})
		ORDER BY se.modified DESC
		""",
		material_request,
		as_dict=True,
	):
		if se.name not in seen:
			seen.add(se.name)
			rows.append(se)

	return {"ok": True, "material_request": material_request, "count": len(rows), "stock_entries": rows}

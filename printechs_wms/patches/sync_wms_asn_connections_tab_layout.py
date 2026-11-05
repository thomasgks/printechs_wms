# -*- coding: utf-8 -*-
"""Apply WMS ASN / TO Connections tab field order when property setter overrides JSON."""

from __future__ import annotations

import json

import frappe

ASN_FIELD_ORDER = [
	"section_break_8spu",
	"naming_series",
	"wms_created_on",
	"wms_modified_on",
	"expected_arrival",
	"supplier",
	"supplier_code",
	"shipment_number",
	"shipment_date",
	"purchase_order",
	"status",
	"currency",
	"total_amount",
	"column_break_yrht",
	"shipment_type",
	"airway_bill",
	"total_ctn",
	"total_shipped_qty",
	"total_received_qty",
	"opened_by",
	"opened_on",
	"conversion_rate",
	"total_amount_sar",
	"default_receiving_warehouse_code",
	"default_receiving_warehouse_name",
	"section_break_ugit",
	"items",
	"connections_tab",
	"wms_connections_section",
	"purchase_receipt",
	"column_break_wms_conn",
	"more_info_tab",
	"wms_ref",
	"wms_exported_by",
	"wms_exported_on",
	"wms_export_status",
	"wms_reserved_by",
	"wms_reserved_on",
	"custom_is_locked",
	"locked_by",
	"locked_on",
	"amended_from",
	"remarks",
]

TO_FIELD_ORDER = [
	"naming_series",
	"wms_created_on",
	"wms_modified_on",
	"to_title",
	"asn",
	"from_warehouse_code",
	"from_warehouse",
	"prepared_by",
	"required_date",
	"status",
	"total_allocated_qty",
	"items_count",
	"section_showroom_matrix",
	"showroom_matrix_html",
	"section_items",
	"items",
	"connections_tab",
	"wms_connections_section",
	"more_info_tab",
	"remarks",
	"amended_from",
]


def _set_field_order(doctype: str, order: list[str]) -> None:
	value = json.dumps(order)
	name = f"{doctype}-main-field_order"
	if frappe.db.exists("Property Setter", name):
		frappe.db.set_value("Property Setter", name, "value", value, update_modified=True)
	else:
		frappe.get_doc(
			{
				"doctype": "Property Setter",
				"doctype_or_field": "DocType",
				"doc_type": doctype,
				"property": "field_order",
				"property_type": "Data",
				"value": value,
				"module": "Printechs WMS",
			}
		).insert(ignore_permissions=True)


def execute():
	frappe.reload_doc("printechs_wms", "doctype", "wms_asn", force=True)
	frappe.reload_doc("printechs_wms", "doctype", "wms_transfer_order", force=True)
	_set_field_order("WMS ASN", ASN_FIELD_ORDER)
	_set_field_order("WMS Transfer Order", TO_FIELD_ORDER)
	frappe.db.commit()

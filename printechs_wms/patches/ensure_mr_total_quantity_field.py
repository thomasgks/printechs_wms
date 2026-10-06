"""Material Request Client Script sets total_quantity; ensure Custom Field exists."""

import frappe
from frappe.custom.doctype.custom_field.custom_field import create_custom_field


def execute():
	if frappe.db.exists("Custom Field", "Material Request-total_quantity"):
		return

	create_custom_field(
		"Material Request",
		{
			"fieldname": "total_quantity",
			"label": "Total Quantity",
			"fieldtype": "Float",
			"insert_after": "scan_barcode",
			"read_only": 1,
			"allow_on_submit": 1,
			"description": "Sum of item qty; updated by Material Request Client Script.",
		},
		ignore_validate=True,
	)
	frappe.db.commit()

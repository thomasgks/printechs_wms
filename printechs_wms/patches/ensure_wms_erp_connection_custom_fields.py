# -*- coding: utf-8 -*-
"""Ensure PR/SE link custom fields exist (works even if fixture sync fails on site)."""

import frappe
from frappe.custom.doctype.custom_field.custom_field import create_custom_field


def _ensure(dt: str, fieldname: str, spec: dict) -> None:
	name = f"{dt}-{fieldname}"
	if frappe.db.exists("Custom Field", name):
		return
	create_custom_field(dt, spec, ignore_validate=True)


def execute():
	_ensure(
		"Purchase Receipt",
		"custom_wms_links_section",
		{
			"fieldname": "custom_wms_links_section",
			"label": "WMS Links",
			"fieldtype": "Section Break",
			"insert_after": "connections_tab",
		},
	)
	_ensure(
		"Purchase Receipt",
		"custom_wms_asn",
		{
			"fieldname": "custom_wms_asn",
			"label": "WMS ASN",
			"fieldtype": "Link",
			"options": "WMS ASN",
			"insert_after": "custom_wms_links_section",
			"read_only": 1,
			"allow_on_submit": 1,
		},
	)

	_ensure(
		"Stock Entry",
		"custom_wms_links_section",
		{
			"fieldname": "custom_wms_links_section",
			"label": "WMS Links",
			"fieldtype": "Section Break",
			"insert_after": "tab_connections",
		},
	)
	_ensure(
		"Stock Entry",
		"custom_wms_asn",
		{
			"fieldname": "custom_wms_asn",
			"label": "WMS ASN",
			"fieldtype": "Link",
			"options": "WMS ASN",
			"insert_after": "custom_wms_links_section",
			"read_only": 1,
			"allow_on_submit": 1,
		},
	)
	_ensure(
		"Stock Entry",
		"custom_wms_transfer_order",
		{
			"fieldname": "custom_wms_transfer_order",
			"label": "WMS Transfer Order",
			"fieldtype": "Link",
			"options": "WMS Transfer Order",
			"insert_after": "custom_wms_asn",
			"read_only": 1,
			"allow_on_submit": 1,
		},
	)
	_ensure(
		"Stock Entry",
		"custom_wms_purchase_receipt",
		{
			"fieldname": "custom_wms_purchase_receipt",
			"label": "WMS Purchase Receipt",
			"fieldtype": "Link",
			"options": "Purchase Receipt",
			"insert_after": "custom_wms_transfer_order",
			"read_only": 1,
			"allow_on_submit": 1,
		},
	)

	frappe.clear_cache(doctype="Purchase Receipt")
	frappe.clear_cache(doctype="Stock Entry")
	frappe.db.commit()

# -*- coding: utf-8 -*-
"""Move WMS custom link fields onto ERP Connections tab (PR / Stock Entry)."""

from __future__ import annotations

import frappe


def _move_custom_field(fieldname: str, insert_after: str) -> None:
	name = frappe.db.get_value("Custom Field", {"fieldname": fieldname}, "name")
	if not name:
		return
	current = frappe.db.get_value("Custom Field", name, "insert_after")
	if current == insert_after:
		return
	frappe.db.set_value("Custom Field", name, "insert_after", insert_after, update_modified=True)


def execute():
	# Purchase Receipt — standard ERPNext tab
	_move_custom_field("custom_wms_links_section", "connections_tab")
	_move_custom_field("custom_wms_asn", "custom_wms_links_section")

	# Stock Entry — standard ERPNext tab
	_move_custom_field("custom_wms_links_section", "tab_connections")
	# Section already chains custom_wms_asn; re-assert order
	_move_custom_field("custom_wms_asn", "custom_wms_links_section")
	_move_custom_field("custom_wms_transfer_order", "custom_wms_asn")
	_move_custom_field("custom_wms_purchase_receipt", "custom_wms_transfer_order")

	frappe.clear_cache(doctype="Purchase Receipt")
	frappe.clear_cache(doctype="Stock Entry")
	frappe.db.commit()

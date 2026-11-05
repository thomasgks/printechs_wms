# -*- coding: utf-8 -*-
"""Backfill PR/SE WMS link custom fields for ERP Connections tab."""
from __future__ import annotations

import frappe

from printechs_wms.api.wms_document_links_repair import (
	backfill_pr_custom_wms_asn_from_remarks,
	sync_asn_primary_purchase_receipt_from_linked_prs,
)


def execute():
	if not frappe.db.exists("DocType", "Custom Field"):
		return

	meta_pr = frappe.get_meta("Purchase Receipt")
	meta_se = frappe.get_meta("Stock Entry")
	has_pr_asn = meta_pr.has_field("custom_wms_asn")
	has_se_asn = meta_se.has_field("custom_wms_asn")
	has_se_to = meta_se.has_field("custom_wms_transfer_order")

	if has_pr_asn and frappe.db.exists("DocType", "WMS ASN Receiving Batch"):
		batches = frappe.get_all(
			"WMS ASN Receiving Batch",
			filters={"purchase_receipt": ["is", "set"], "asn": ["is", "set"]},
			fields=["purchase_receipt", "asn"],
		)
		for row in batches:
			pr_name = row.get("purchase_receipt")
			asn_name = row.get("asn")
			if not pr_name or not asn_name:
				continue
			current = frappe.db.get_value("Purchase Receipt", pr_name, "custom_wms_asn")
			if not current:
				frappe.db.set_value(
					"Purchase Receipt",
					pr_name,
					"custom_wms_asn",
					asn_name,
					update_modified=False,
				)

	if has_pr_asn and frappe.db.exists("DocType", "WMS ASN"):
		rows = frappe.get_all(
			"WMS ASN",
			filters={"purchase_receipt": ["is", "set"]},
			fields=["name", "purchase_receipt"],
		)
		for row in rows:
			pr_name = row.get("purchase_receipt")
			asn_name = row.get("name")
			if not pr_name or not asn_name:
				continue
			current = frappe.db.get_value("Purchase Receipt", pr_name, "custom_wms_asn")
			if not current:
				frappe.db.set_value(
					"Purchase Receipt",
					pr_name,
					"custom_wms_asn",
					asn_name,
					update_modified=False,
				)

	if has_se_asn or has_se_to:
		# Receipt entries: copy WMS links from in-transit parent when receipt is blank
		if meta_se.has_field("custom_in_transit_stock_entry"):
			receipts = frappe.get_all(
				"Stock Entry",
				filters={
					"docstatus": ["<", 2],
					"custom_in_transit_stock_entry": ["is", "set"],
				},
				fields=["name", "custom_in_transit_stock_entry"],
				limit=5000,
			)
			for r in receipts:
				parent = r.get("custom_in_transit_stock_entry")
				if not parent:
					continue
				parent_row = frappe.db.get_value(
					"Stock Entry",
					parent,
					["custom_wms_asn", "custom_wms_transfer_order", "custom_wms_purchase_receipt"],
					as_dict=True,
				)
				if not parent_row:
					continue
				updates = {}
				if has_se_asn and parent_row.get("custom_wms_asn"):
					if not frappe.db.get_value("Stock Entry", r.name, "custom_wms_asn"):
						updates["custom_wms_asn"] = parent_row.custom_wms_asn
				if has_se_to and parent_row.get("custom_wms_transfer_order"):
					if not frappe.db.get_value("Stock Entry", r.name, "custom_wms_transfer_order"):
						updates["custom_wms_transfer_order"] = parent_row.custom_wms_transfer_order
				if has_se_asn and meta_se.has_field("custom_wms_purchase_receipt") and parent_row.get(
					"custom_wms_purchase_receipt"
				):
					if not frappe.db.get_value("Stock Entry", r.name, "custom_wms_purchase_receipt"):
						updates["custom_wms_purchase_receipt"] = parent_row.custom_wms_purchase_receipt
				for field, val in updates.items():
					frappe.db.set_value("Stock Entry", r.name, field, val, update_modified=False)

	if has_pr_asn:
		backfill_pr_custom_wms_asn_from_remarks()
		sync_asn_primary_purchase_receipt_from_linked_prs()
	else:
		frappe.db.commit()

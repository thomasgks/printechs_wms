# -*- coding: utf-8 -*-
"""Repair WMS ASN ↔ Purchase Receipt links (support / one-off)."""
from __future__ import annotations

import re

import frappe
from frappe import _
from frappe.utils import cstr

from printechs_wms.api.asn_to_purchase_receipt import WMS_ASN_TAG_PREFIX
from printechs_wms.utils.wms_document_links import link_purchase_receipt_to_wms_asn

_ASN_TAG_RE = re.compile(r"WMS-ASN:([A-Za-z0-9\-_.]+)")


@frappe.whitelist()
def link_purchase_receipts_to_asn(asn_no: str, purchase_receipts=None):
	"""
	Set custom_wms_asn (+ optional ASN primary purchase_receipt) for existing PRs.

	purchase_receipts: JSON list of PR names, or comma-separated string.
	"""
	asn_no = cstr(asn_no).strip()
	if not asn_no or not frappe.db.exists("WMS ASN", asn_no):
		frappe.throw(_("WMS ASN not found: {0}").format(asn_no))

	meta = frappe.get_meta("Purchase Receipt")

	if isinstance(purchase_receipts, str):
		purchase_receipts = [p.strip() for p in purchase_receipts.replace(",", "\n").split() if p.strip()]
	if not purchase_receipts:
		frappe.throw(_("purchase_receipts is required (list of Purchase Receipt names)"))

	linked = []
	for pr_name in purchase_receipts:
		if not frappe.db.exists("Purchase Receipt", pr_name):
			frappe.throw(_("Purchase Receipt not found: {0}").format(pr_name))
		pr = frappe.get_doc("Purchase Receipt", pr_name)
		from printechs_wms.api.asn_to_purchase_receipt import (
			_apply_shipment_from_asn_to_pr_header,
			_tag_pr_for_wms_asn,
		)

		_tag_pr_for_wms_asn(pr, asn_no)
		updates = {"custom_wms_asn": asn_no} if meta.has_field("custom_wms_asn") else {}
		if int(pr.docstatus or 0) == 1:
			if updates:
				frappe.db.set_value("Purchase Receipt", pr_name, updates, update_modified=False)
			remarks = pr.remarks or ""
			if f"{WMS_ASN_TAG_PREFIX}{asn_no}" not in remarks:
				frappe.db.set_value(
					"Purchase Receipt",
					pr_name,
					"remarks",
					f"{remarks}\n{WMS_ASN_TAG_PREFIX}{asn_no}".strip(),
					update_modified=False,
				)
			_apply_shipment_from_asn_to_pr_header(pr, asn_no)
			# Persist safe header shipment fields without full save validation
			for fn in ("custom_wms_shipment_number", "custom_shipment_number", "shipment_number"):
				if not meta.has_field(fn):
					continue
				df = meta.get_field(fn)
				if df and df.fieldtype == "Link":
					continue
				val = frappe.db.get_value("WMS ASN", asn_no, "shipment_number")
				if val and not frappe.db.get_value("Purchase Receipt", pr_name, fn):
					frappe.db.set_value("Purchase Receipt", pr_name, fn, val, update_modified=False)
		else:
			_apply_shipment_from_asn_to_pr_header(pr, asn_no)
			if updates:
				for k, v in updates.items():
					pr.set(k, v)
			pr.flags.ignore_permissions = True
			pr.flags.ignore_mandatory = True
			pr.save()

		link_purchase_receipt_to_wms_asn(
			pr,
			asn_no,
			update_asn_header_link=True,
			only_if_asn_pr_empty=len(linked) > 0,
		)
		linked.append(pr_name)

	frappe.db.commit()
	return {"ok": True, "asn_no": asn_no, "linked_purchase_receipts": linked}


def backfill_pr_custom_wms_asn_from_remarks(limit: int = 5000) -> dict:
	"""Parse WMS-ASN: tags in PR remarks (grouped batch PRs)."""
	meta = frappe.get_meta("Purchase Receipt")
	if not meta.has_field("custom_wms_asn"):
		return {"ok": False, "reason": "custom_wms_asn missing on Purchase Receipt"}

	rows = frappe.get_all(
		"Purchase Receipt",
		filters={"docstatus": ["!=", 2]},
		fields=["name", "remarks", "custom_wms_asn"],
		limit_page_length=limit,
		order_by="modified desc",
	)
	updated = []
	for row in rows:
		if cstr(row.get("custom_wms_asn")).strip():
			continue
		remarks = row.get("remarks") or ""
		match = _ASN_TAG_RE.search(remarks)
		if not match:
			continue
		asn_name = match.group(1).strip()
		if not frappe.db.exists("WMS ASN", asn_name):
			continue
		frappe.db.set_value(
			"Purchase Receipt",
			row.name,
			"custom_wms_asn",
			asn_name,
			update_modified=False,
		)
		updated.append({"purchase_receipt": row.name, "asn": asn_name})

	frappe.db.commit()
	return {"ok": True, "updated_count": len(updated), "updated": updated}


def sync_asn_primary_purchase_receipt_from_linked_prs() -> dict:
	"""Set WMS ASN.purchase_receipt to latest PR with custom_wms_asn when header link empty."""
	if not frappe.get_meta("Purchase Receipt").has_field("custom_wms_asn"):
		return {"ok": False, "reason": "custom_wms_asn missing"}

	asns = frappe.get_all(
		"WMS ASN",
		filters={"docstatus": ["<", 2]},
		pluck="name",
		limit_page_length=5000,
	)
	set_count = 0
	for asn_name in asns:
		if frappe.db.get_value("WMS ASN", asn_name, "purchase_receipt"):
			continue
		pr_name = frappe.db.get_value(
			"Purchase Receipt",
			{"custom_wms_asn": asn_name, "docstatus": ["!=", 2]},
			"name",
			order_by="modified desc",
		)
		if pr_name:
			frappe.db.set_value(
				"WMS ASN",
				asn_name,
				"purchase_receipt",
				pr_name,
				update_modified=False,
			)
			set_count += 1

	frappe.db.commit()
	return {"ok": True, "asn_headers_updated": set_count}

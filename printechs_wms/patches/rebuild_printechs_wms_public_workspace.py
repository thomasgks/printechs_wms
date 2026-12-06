# -*- coding: utf-8 -*-
"""One public Printechs WMS workspace with full DocType/Report links for all users."""

from __future__ import annotations

import json

import frappe


WORKSPACE_TITLE = "Printechs WMS"

# (card label, [(link_type, link_to, optional label override), ...])
LINK_GROUPS: list[tuple[str, list[tuple[str, str, str | None]]]] = [
	(
		"Dashboard & monitoring",
		[
			("Page", "wms-management-dashboard", "WMS Management Dashboard"),
			("DocType", "WMS Dashboard Snapshot", None),
			("DocType", "WMS Carton Activity", None),
			("DocType", "WMS Posting Queue", None),
		],
	),
	(
		"Master data",
		[
			("DocType", "WMS Warehouse Map", "Warehouse map"),
			("DocType", "WMS Bin Location", None),
			("DocType", "WMS Location Map", None),
			("DocType", "WMS Carton", None),
		],
	),
	(
		"Inbound (ASN)",
		[
			("DocType", "WMS ASN", None),
			("DocType", "WMS ASN Receiving Batch", None),
		],
	),
	(
		"Inventory",
		[
			("DocType", "WMS Stock Balance", None),
			("DocType", "WMS Stock Ledger Entry", None),
			("DocType", "WMS Relocation Session", None),
		],
	),
	(
		"Outbound & transfer",
		[
			("DocType", "WMS Transfer Order", None),
		],
	),
	(
		"Cycle count",
		[
			("DocType", "WMS Cycle Count Batch", None),
			("DocType", "WMS Cycle Count Task", None),
		],
	),
	(
		"Integration",
		[
			("DocType", "WMS Integration Settings", None),
			("DocType", "WMS Integration Event Log", None),
		],
	),
	(
		"Reports",
		[
			("Report", "WMS Stock Balance Report", None),
			("Report", "WMS Stock Movement Report", None),
			("Report", "WMS Stock Ledger Entry", None),
			("Report", "WMS vs ERP Stock Variance", None),
			("Report", "WMS Cycle Count Scan Report", None),
		],
	),
]

SHORTCUTS: list[dict] = [
	{"type": "Page", "link_to": "wms-management-dashboard", "label": "WMS Dashboard", "icon": "dashboard", "color": "Blue"},
	{"type": "DocType", "link_to": "WMS Stock Balance", "label": "Stock Balance", "color": "Green"},
	{"type": "DocType", "link_to": "WMS Stock Ledger Entry", "label": "Stock Ledger", "color": "Grey"},
	{"type": "DocType", "link_to": "WMS ASN", "label": "WMS ASN", "color": "Orange"},
	{"type": "DocType", "link_to": "WMS Transfer Order", "label": "Transfer Order", "color": "Grey"},
	{"type": "DocType", "link_to": "WMS Cycle Count Batch", "label": "Cycle Count Batch", "color": "Grey"},
	{"type": "Report", "link_to": "WMS vs ERP Stock Variance", "label": "WMS vs ERP Variance", "color": "Red"},
	{"type": "DocType", "link_to": "WMS Integration Settings", "label": "Integration Settings", "icon": "setting", "color": "Grey"},
]


def _link_exists(link_type: str, link_to: str) -> bool:
	if link_type == "DocType":
		return bool(frappe.db.exists("DocType", link_to))
	if link_type == "Report":
		return bool(frappe.db.exists("Report", link_to))
	if link_type == "Page":
		return bool(frappe.db.exists("Page", link_to))
	return False


def _default_label(link_type: str, link_to: str) -> str:
	if link_type == "DocType":
		return link_to
	if link_type == "Report":
		return link_to
	return link_to


def _rebuild_content(ws) -> str:
	content: list[dict] = [
		{
			"id": "wms-header",
			"type": "header",
			"data": {"text": '<span class="h4">Printechs WMS</span>', "col": 12},
		}
	]
	if ws.shortcuts:
		content.append({"id": "wms-spacer-1", "type": "spacer", "data": {"col": 12}})
		content.append(
			{
				"id": "wms-sh-header",
				"type": "header",
				"data": {"text": '<span class="h4"><b>Quick access</b></span>', "col": 12},
			}
		)
		for s in ws.shortcuts:
			content.append(
				{
					"id": f"wms-sc-{s.name}",
					"type": "shortcut",
					"data": {"shortcut_name": s.name, "col": 3},
				}
			)
	if ws.links:
		content.append({"id": "wms-spacer-2", "type": "spacer", "data": {"col": 12}})
		content.append(
			{
				"id": "wms-links-header",
				"type": "header",
				"data": {"text": '<span class="h4"><b>Modules &amp; reports</b></span>', "col": 12},
			}
		)
		for link in ws.links:
			if link.type == "Card Break":
				content.append(
					{
						"id": f"wms-card-{link.name}",
						"type": "card",
						"data": {"card_name": link.label, "col": 4},
					}
				)
	return json.dumps(content)


def execute():
	# Hide duplicate private workspace from fixtures
	for extra in ("Printechs WMS-Administrator",):
		if frappe.db.exists("Workspace", extra):
			frappe.db.set_value("Workspace", extra, {"is_hidden": 1, "public": 0}, update_modified=False)

	if frappe.db.exists("Workspace", WORKSPACE_TITLE):
		ws = frappe.get_doc("Workspace", WORKSPACE_TITLE)
	else:
		ws = frappe.new_doc("Workspace")
		ws.label = WORKSPACE_TITLE
		ws.title = WORKSPACE_TITLE

	ws.module = "Printechs WMS"
	ws.public = 1
	ws.for_user = ""
	ws.is_hidden = 0
	ws.sequence_id = 1

	ws.set("links", [])
	idx = 1
	for card_label, entries in LINK_GROUPS:
		ws.append(
			"links",
			{
				"type": "Card Break",
				"label": card_label,
				"link_type": "",
				"link_to": "",
				"idx": idx,
			},
		)
		idx += 1
		for link_type, link_to, label_override in entries:
			if not _link_exists(link_type, link_to):
				continue
			ws.append(
				"links",
				{
					"type": "Link",
					"label": label_override or _default_label(link_type, link_to),
					"link_type": link_type,
					"link_to": link_to,
					"idx": idx,
				},
			)
			idx += 1

	ws.set("shortcuts", [])
	for spec in SHORTCUTS:
		if not _link_exists(spec["type"], spec["link_to"]):
			continue
		row = {
			"type": spec["type"],
			"link_to": spec["link_to"],
			"label": spec["label"],
			"color": spec.get("color") or "Grey",
			"doc_view": "List" if spec["type"] == "DocType" else "",
		}
		if spec.get("icon"):
			row["icon"] = spec["icon"]
		ws.append("shortcuts", row)

	ws.flags.ignore_permissions = True
	ws.save()

	ws.reload()
	ws.content = _rebuild_content(ws)
	ws.save(ignore_permissions=True)

	frappe.db.commit()

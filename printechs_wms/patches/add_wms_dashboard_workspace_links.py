"""Add management dashboard shortcuts to Printechs WMS workspace(s)."""

from __future__ import annotations

import json

import frappe


NEW_SHORTCUTS = [
	{
		"type": "Page",
		"link_to": "wms-management-dashboard",
		"doc_view": "",
		"label": "WMS Management Dashboard",
		"color": "Blue",
		"icon": "dashboard",
	},
	{
		"type": "DocType",
		"link_to": "WMS Dashboard Snapshot",
		"doc_view": "List",
		"label": "WMS Dashboard Snapshot",
		"color": "Grey",
		"icon": "list",
	},
	{
		"type": "DocType",
		"link_to": "WMS Carton Activity",
		"doc_view": "List",
		"label": "WMS Carton Activity",
		"color": "Green",
		"icon": "package",
	},
	{
		"type": "DocType",
		"link_to": "WMS Posting Queue",
		"doc_view": "List",
		"label": "WMS Posting Queue",
		"color": "Orange",
		"icon": "queue",
	},
]


def _shortcut_block(shortcut_row_name: str) -> dict:
	return {
		"id": f"wms-dash-{shortcut_row_name}",
		"type": "shortcut",
		"data": {"shortcut_name": shortcut_row_name, "col": 3},
	}


def execute():
	workspaces = frappe.get_all(
		"Workspace",
		filters={"module": "Printechs WMS"},
		pluck="name",
	)
	if not workspaces:
		workspaces = frappe.get_all(
			"Workspace",
			filters={"title": "Printechs WMS"},
			pluck="name",
		)

	for ws_name in workspaces:
		ws = frappe.get_doc("Workspace", ws_name)
		ws.public = 1
		existing = {(s.type, s.link_to) for s in (ws.shortcuts or [])}
		added_names = []

		for spec in NEW_SHORTCUTS:
			key = (spec["type"], spec["link_to"])
			if key in existing:
				continue
			ws.append("shortcuts", spec)
			existing.add(key)

		if ws.is_dirty():
			ws.save(ignore_permissions=True)

	frappe.db.commit()

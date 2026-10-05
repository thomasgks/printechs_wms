"""Fix broken workspace shortcut blocks (null shortcut_name) and add Integration Settings link."""

from __future__ import annotations

import json

import frappe


def execute():
	names = frappe.get_all(
		"Workspace",
		filters={"module": "Printechs WMS"},
		pluck="name",
	)
	for ws_name in names:
		ws = frappe.get_doc("Workspace", ws_name)
		ws.public = 1

		has_settings = any(s.link_to == "WMS Integration Settings" for s in (ws.shortcuts or []))
		if not has_settings:
			ws.append(
				"shortcuts",
				{
					"type": "DocType",
					"link_to": "WMS Integration Settings",
					"label": "WMS Integration Settings",
					"icon": "setting",
					"color": "Grey",
				},
			)

		ws.save(ignore_permissions=True)

		# Rebuild content shortcuts from saved child rows (have stable `name`)
		ws = frappe.get_doc("Workspace", ws_name)
		content = []
		try:
			old = json.loads(ws.content or "[]")
		except Exception:
			old = []
		header = next((b for b in old if b.get("type") == "header"), None)
		if header:
			content.append(header)
		else:
			content.append(
				{
					"id": "wms-header",
					"type": "header",
					"data": {"text": '<span class="h4">Printechs WMS</span>', "col": 12},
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

		ws.content = json.dumps(content)
		ws.save(ignore_permissions=True)

	frappe.db.commit()

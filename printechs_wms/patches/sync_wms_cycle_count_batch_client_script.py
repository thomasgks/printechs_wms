# -*- coding: utf-8 -*-
"""Keep WMS Cycle Count Batch Client Script enabled and synced from public/js."""


def execute():
	import frappe
	from pathlib import Path

	name = "WMS Cycle Count Batch"
	if not frappe.db.exists("Client Script", name):
		return

	app_root = Path(frappe.get_app_path("printechs_wms"))
	script_path = app_root / "public" / "js" / "wms_cycle_count_batch.js"
	if not script_path.is_file():
		return

	script = script_path.read_text(encoding="utf-8")
	frappe.db.set_value(
		"Client Script",
		name,
		{"enabled": 1, "script": script},
		update_modified=False,
	)
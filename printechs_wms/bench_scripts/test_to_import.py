# bench --site moosa.local execute printechs_wms.bench_scripts.test_to_import.run
import frappe
from printechs_wms.api.transfer_order_import import import_transfer_order_from_excel


def run():
	import glob
	import os

	path = "/home/erpnext/frappe-bench/apps/printechs_wms/doc/TO_EXT_00009_import_ready.xlsx"
	if not os.path.isfile(path):
		frappe.throw(f"Missing {path}")
	with open(path, "rb") as f:
		content = f.read()
	file_doc = frappe.get_doc(
		{
			"doctype": "File",
			"file_name": "TO_test_import.xlsx",
			"is_private": 0,
			"content": content,
		}
	)
	file_doc.save(ignore_permissions=True)
	frappe.db.commit()
	out = import_transfer_order_from_excel(file_url=file_doc.file_url, create_new=1, submit=0)
	print(frappe.as_json(out, indent=2))

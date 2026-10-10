# Copyright (c) 2026, printechs and contributors
# For license information, please see license.txt

import frappe
from frappe.model.document import Document

from printechs_wms.api.stock_balance_desktop import location_id_for_desktop


class WMSStockBalance(Document):
	def as_dict(self, no_nulls=False, no_default_fields=False, convert_dates_to_str=False):
		d = super().as_dict(
			no_nulls=no_nulls,
			no_default_fields=no_default_fields,
			convert_dates_to_str=convert_dates_to_str,
		)
		loc_id = location_id_for_desktop(d.get("location"))
		d["bin_location"] = loc_id
		d["location_id"] = loc_id
		carton = (d.get("carton") or "").strip()
		d["carton_id"] = carton
		return d

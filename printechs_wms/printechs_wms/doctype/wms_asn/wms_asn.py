# Copyright (c) 2026, printechs and contributors
# For license information, please see license.txt

import frappe
from frappe.model.document import Document

from printechs_wms.api.wms_asn_validation import validate_wms_asn


class WMSASN(Document):
	def validate(self):
		from printechs_wms.printechs_wms.utils.wms_doc_timestamps import sync_wms_display_timestamps

		sync_wms_display_timestamps(self)
		validate_wms_asn(self, for_submit=False)

	def before_submit(self):
		validate_wms_asn(self, for_submit=True)

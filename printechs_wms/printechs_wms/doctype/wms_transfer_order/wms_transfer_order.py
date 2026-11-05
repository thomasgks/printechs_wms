# Copyright (c) 2026, printechs and contributors
# For license information, please see license.txt

import frappe
from frappe.model.document import Document

from printechs_wms.api.transfer_order_validation import validate_transfer_order


class WMSTransferOrder(Document):
	def validate(self):
		from printechs_wms.printechs_wms.utils.wms_doc_timestamps import sync_wms_display_timestamps

		sync_wms_display_timestamps(self)
		validate_transfer_order(self, for_submit=False)

	def before_submit(self):
		validate_transfer_order(self, for_submit=True)

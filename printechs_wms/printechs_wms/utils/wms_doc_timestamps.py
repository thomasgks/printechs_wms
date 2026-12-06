"""Display created/modified on WMS ASN and WMS Transfer Order forms and lists."""

from __future__ import annotations

from frappe.utils import now_datetime


def sync_wms_display_timestamps(doc) -> None:
	if not doc.meta.has_field("wms_created_on"):
		return
	if not doc.get("wms_created_on"):
		doc.wms_created_on = doc.get("creation") or now_datetime()
	if doc.meta.has_field("wms_modified_on"):
		doc.wms_modified_on = doc.get("modified") or now_datetime()

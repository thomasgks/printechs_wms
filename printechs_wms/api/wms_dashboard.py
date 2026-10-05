"""
Read APIs for ERPNext management dashboard and reports (HQ; no direct WMS access).
"""

from __future__ import annotations

import json
from datetime import datetime

import frappe
from frappe import _
from frappe.utils import add_to_date, get_datetime, now_datetime

from printechs_wms.api.wms_integration_settings_util import get_wms_integration_settings


@frappe.whitelist(methods=["POST"])
def upsert_snapshot():
	"""
	Alias used by Printechs-WMS-API «Publish dashboard».
	Same as printechs_wms.api.wms_tracking_push.receive_dashboard_snapshot
	"""
	from printechs_wms.api.wms_tracking_push import receive_dashboard_snapshot

	return receive_dashboard_snapshot()


def _get_stale_warning_seconds() -> int:
	settings = get_wms_integration_settings()
	return int(getattr(settings, "dashboard_stale_warning_seconds", None) or 300)


@frappe.whitelist()
def get_management_dashboard(warehouse: str | None = None):
	"""
	Returns parsed snapshot + metadata for Workspace / Page UI.
	"""
	if not warehouse:
		settings = get_wms_integration_settings()
		warehouse = settings.default_receiving_warehouse or settings.default_source_warehouse
	if not warehouse:
		frappe.throw(_("warehouse is required (or set default warehouse in WMS Integration Settings)"))

	row = frappe.db.get_value(
		"WMS Dashboard Snapshot",
		warehouse,
		[
			"warehouse",
			"company",
			"as_of_utc",
			"display_timezone",
			"last_wms_push_at",
			"event_sequence",
			"replication_lag_seconds",
			"payload_json",
			"payload_version",
		],
		as_dict=True,
	)

	stale_seconds = _get_stale_warning_seconds()
	warning = None
	if not row:
		return {
			"warehouse": warehouse,
			"dashboard": {},
			"meta": {"stale": True, "message": _("No snapshot received from WMS yet.")},
		}

	last_push = row.last_wms_push_at
	if last_push:
		age = (now_datetime() - get_datetime(last_push)).total_seconds()
		if age > stale_seconds:
			warning = _("Last WMS push was {0} seconds ago (limit {1}).").format(int(age), stale_seconds)

	try:
		dashboard = json.loads(row.payload_json or "{}")
	except Exception:
		dashboard = {}
		warning = (warning or "") + " " + _("Invalid payload_json on snapshot.")

	pending_post = frappe.db.count("WMS Posting Queue", {"posting_status": ["in", ["Draft", "Failed"]]})

	return {
		"warehouse": warehouse,
		"dashboard": dashboard,
		"meta": {
			"as_of_utc": row.as_of_utc,
			"display_timezone": row.display_timezone,
			"last_wms_push_at": row.last_wms_push_at,
			"event_sequence": row.event_sequence,
			"replication_lag_seconds": row.replication_lag_seconds,
			"payload_version": row.payload_version,
			"posting_queue_pending": pending_post,
			"stale_warning": warning,
		},
	}


@frappe.whitelist()
def get_picker_productivity(
	from_date: str | None = None,
	to_date: str | None = None,
	warehouse: str | None = None,
	direction: str | None = None,
):
	"""
	Simple productivity report from WMS Carton Activity (completed cartons).
	"""
	if not to_date:
		to_date = frappe.utils.today()
	if not from_date:
		from_date = add_to_date(to_date, days=-1)

	filters = {
		"status": "Completed",
		"finished_at": ["between", [f"{from_date} 00:00:00", f"{to_date} 23:59:59"]],
	}
	if warehouse:
		filters["warehouse"] = warehouse
	if direction:
		filters["direction"] = direction

	conditions = ["status = %s", "finished_at BETWEEN %s AND %s"]
	values: list = ["Completed", f"{from_date} 00:00:00", f"{to_date} 23:59:59"]
	if warehouse:
		conditions.append("warehouse = %s")
		values.append(warehouse)
	if direction:
		conditions.append("direction = %s")
		values.append(direction)

	where = " AND ".join(conditions)
	rows = frappe.db.sql(
		f"""
		SELECT
			picker_user_id,
			picker_name,
			direction,
			COUNT(*) AS cartons_completed,
			COALESCE(SUM(verified_pieces), 0) AS total_pieces,
			COALESCE(SUM(active_seconds), 0) AS total_active_seconds
		FROM `tabWMS Carton Activity`
		WHERE {where}
		GROUP BY picker_user_id, picker_name, direction
		ORDER BY cartons_completed DESC
		""",
		values,
		as_dict=True,
	)

	return {"from_date": from_date, "to_date": to_date, "rows": rows}


@frappe.whitelist()
def get_asn_activity_summary(asn_ref: str, warehouse: str | None = None):
	"""Drill-down: carton activities for one ASN (source_document_ref or wms_asn)."""
	filters = [
		["direction", "=", "ASN Receive"],
		["source_document_ref", "=", asn_ref],
	]
	if warehouse:
		filters.append(["warehouse", "=", warehouse])

	activities = frappe.get_all(
		"WMS Carton Activity",
		filters=filters,
		fields="*",
		order_by="started_at asc",
	)
	return {"asn_ref": asn_ref, "activities": activities}

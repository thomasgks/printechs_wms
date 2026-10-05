"""
Inbound push from central WMS API / Desktop scheduler (outbound from warehouse to ERP).

POST JSON bodies; idempotent by activity_key (carton activity) and event_sequence (snapshot).
"""

from __future__ import annotations

import json
from typing import Any

import frappe
from frappe import _
from frappe.utils import cint, flt, get_datetime, now_datetime

from printechs_wms.api.wms_integration import _create_event_log, _get_payload, _is_event_processed


def _validate_inbound_caller():
	"""Optional shared secret from WMS Integration Settings."""
	from printechs_wms.api.wms_integration_settings_util import get_wms_integration_settings

	settings = get_wms_integration_settings()
	secret = getattr(settings, "wms_inbound_api_key", None) or settings.get_password(
		"wms_inbound_api_key", raise_exception=False
	)
	if not secret:
		return
	header = (frappe.get_request_header("X-WMS-Integration-Key") or "").strip()
	if header != secret:
		frappe.throw(_("Invalid or missing X-WMS-Integration-Key"), frappe.AuthenticationError)


def _parse_dt(value):
	if not value:
		return None
	return get_datetime(value)


def _upsert_carton_activity(row: dict) -> str:
	activity_key = (row.get("activity_key") or "").strip()
	if not activity_key:
		frappe.throw(_("Each activity row requires activity_key"))

	warehouse = row.get("warehouse")
	if not warehouse:
		frappe.throw(_("warehouse is required on each activity row"))

	direction = row.get("direction")
	if direction not in ("ASN Receive", "Transfer Out", "Transfer In"):
		# allow WMS shorthand
		_map = {
			"ASN_RECEIVE": "ASN Receive",
			"TRANSFER_OUT": "Transfer Out",
			"TRANSFER_IN": "Transfer In",
		}
		direction = _map.get((row.get("direction") or "").upper(), direction)
	if direction not in ("ASN Receive", "Transfer Out", "Transfer In"):
		frappe.throw(_("Invalid direction for activity_key {0}").format(activity_key))

	fields = {
		"warehouse": warehouse,
		"direction": direction,
		"wms_carton_id": row.get("wms_carton_id") or row.get("carton_id"),
		"status": row.get("status") or "Open",
		"source_document_type": row.get("source_document_type"),
		"source_document_ref": row.get("source_document_ref"),
		"material_request": row.get("material_request"),
		"wms_asn": row.get("wms_asn"),
		"picking_wave_ref": row.get("picking_wave_ref"),
		"receiving_batch_ref": row.get("receiving_batch_ref"),
		"picker_user_id": row.get("picker_user_id"),
		"picker_name": row.get("picker_name"),
		"device_id": row.get("device_id"),
		"session_id": row.get("session_id"),
		"started_at": _parse_dt(row.get("started_at") or row.get("started_at_utc")),
		"finished_at": _parse_dt(row.get("finished_at") or row.get("finished_at_utc")),
		"paused_seconds": cint(row.get("paused_seconds")),
		"active_seconds": cint(row.get("active_seconds")),
		"verified_pieces": flt(row.get("verified_pieces")),
		"verified_lines": cint(row.get("verified_lines")),
		"erp_reference_doctype": row.get("erp_reference_doctype"),
		"erp_reference_name": row.get("erp_reference_name"),
		"erp_posting_status": row.get("erp_posting_status"),
		"last_wms_event_id": row.get("event_id") or row.get("last_wms_event_id"),
		"remarks": row.get("remarks"),
	}

	if not fields["wms_carton_id"]:
		frappe.throw(_("wms_carton_id is required for activity_key {0}").format(activity_key))

	name = frappe.db.exists("WMS Carton Activity", activity_key)
	if name:
		frappe.db.set_value("WMS Carton Activity", activity_key, fields, update_modified=True)
		return activity_key

	doc = frappe.get_doc({"doctype": "WMS Carton Activity", "activity_key": activity_key, **fields})
	doc.insert(ignore_permissions=True)
	return doc.name


@frappe.whitelist(methods=["POST"])
def receive_tracking_batch():
	"""
	Batch upsert carton activities + optional integration events.

	Body:
	{
	  "warehouse": "WH-MAIN",
	  "activities": [ { activity_key, direction, wms_carton_id, ... } ],
	  "events": [ { event_uuid, event_type, event_time, payload... } ]  // optional audit
	}
	"""
	_validate_inbound_caller()
	payload = _get_payload()
	activities = payload.get("activities") or []
	if not isinstance(activities, list):
		frappe.throw(_("activities must be a list"))

	results = {"upserted": [], "skipped_events": [], "processed_events": []}

	for row in activities:
		if not isinstance(row, dict):
			continue
		if payload.get("warehouse") and not row.get("warehouse"):
			row["warehouse"] = payload.get("warehouse")
		key = _upsert_carton_activity(row)
		results["upserted"].append(key)

	for ev in payload.get("events") or []:
		if not isinstance(ev, dict):
			continue
		event_uuid = ev.get("event_uuid")
		if not event_uuid:
			continue
		if _is_event_processed(event_uuid):
			results["skipped_events"].append(event_uuid)
			continue
		try:
			_create_event_log(ev)
			results["processed_events"].append(event_uuid)
		except Exception:
			if _is_event_processed(event_uuid):
				results["skipped_events"].append(event_uuid)
			else:
				raise

	frappe.db.commit()
	return {"status": "ok", **results}


@frappe.whitelist(methods=["POST"])
def receive_dashboard_snapshot():
	"""
	Replace dashboard KPI payload for one warehouse (HQ reads from ERP).

	Body:
	{
	  "warehouse": "WH-MAIN",
	  "company": "...",
	  "as_of_utc": "2026-10-05T16:00:00",
	  "display_timezone": "Asia/Riyadh",
	  "wms_server_id": "wms-api-1",
	  "event_sequence": 120034,
	  "replication_lag_seconds": 12,
	  "payload_version": 1,
	  "dashboard": { ... kpis, asn_summary, mr_summary, lists ... }
	}
	"""
	_validate_inbound_caller()
	payload = _get_payload()
	warehouse = payload.get("warehouse")
	if not warehouse:
		frappe.throw(_("warehouse is required"))

	dashboard = payload.get("dashboard")
	if dashboard is None:
		dashboard = {k: v for k, v in payload.items() if k not in (
			"warehouse", "company", "as_of_utc", "display_timezone", "wms_server_id",
			"event_sequence", "replication_lag_seconds", "payload_version",
		)}

	payload_json = json.dumps(dashboard, ensure_ascii=False)
	fields = {
		"company": payload.get("company"),
		"as_of_utc": _parse_dt(payload.get("as_of_utc")) or now_datetime(),
		"display_timezone": payload.get("display_timezone") or "Asia/Riyadh",
		"wms_server_id": payload.get("wms_server_id"),
		"event_sequence": cint(payload.get("event_sequence")),
		"replication_lag_seconds": cint(payload.get("replication_lag_seconds")),
		"last_wms_push_at": now_datetime(),
		"payload_json": payload_json,
		"payload_version": cint(payload.get("payload_version") or 1),
	}

	if frappe.db.exists("WMS Dashboard Snapshot", warehouse):
		frappe.db.set_value("WMS Dashboard Snapshot", warehouse, fields, update_modified=True)
	else:
		doc = frappe.get_doc({"doctype": "WMS Dashboard Snapshot", "warehouse": warehouse, **fields})
		doc.insert(ignore_permissions=True)

	frappe.db.commit()
	return {
		"status": "ok",
		"warehouse": warehouse,
		"event_sequence": fields["event_sequence"],
		"as_of_utc": str(fields["as_of_utc"]),
	}


@frappe.whitelist(methods=["GET", "POST"])
def get_sync_status():
	"""Health check for WMS scheduler: last push times and pending posting queue count."""
	warehouse = frappe.form_dict.get("warehouse")
	out: dict[str, Any] = {"posting_queue_pending": frappe.db.count("WMS Posting Queue", {"posting_status": ["in", ["Draft", "Failed"]]})}
	if warehouse:
		snap = frappe.db.get_value(
			"WMS Dashboard Snapshot",
			warehouse,
			["as_of_utc", "last_wms_push_at", "event_sequence", "replication_lag_seconds"],
			as_dict=True,
		)
		out["snapshot"] = snap
	return out

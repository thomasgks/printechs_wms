# -*- coding: utf-8 -*-
"""Shared filters for WMS desktop/mobile ERP pull (MR, ASN, TO)."""

from __future__ import annotations

import frappe

MR_TERMINAL_STATUSES = ("Transferred", "Stopped", "Cancelled")
ASN_TERMINAL_STATUSES = ("Completed", "Cancelled")
TO_TERMINAL_STATUSES = ("Completed", "Cancelled")


def truthy(v) -> bool:
	if v is None:
		return False
	if isinstance(v, bool):
		return v
	s = str(v).strip().lower()
	return s in {"1", "true", "yes", "y", "on"}


def apply_docstatus_submitted_only(filters: dict, *, docstatus_param=None) -> dict:
	"""Force docstatus=1 for operational sync; ignore client attempts to pull drafts."""
	ds = 1
	if docstatus_param is not None and str(docstatus_param).strip().isdigit():
		# Only allow submitted for WMS clients
		if int(docstatus_param) != 1:
			frappe.throw(
				frappe._("WMS sync only allows submitted documents (docstatus=1)."),
				title=frappe._("Invalid sync filter"),
			)
	filters["docstatus"] = ds
	return filters


def exclude_terminal_statuses(
	filters: dict,
	*,
	doctype: str,
	terminal_statuses: tuple[str, ...],
	exclude_completed: bool = True,
	include_completed: bool = False,
) -> dict:
	if include_completed or not exclude_completed:
		return filters
	if not terminal_statuses:
		return filters
	if frappe.get_meta(doctype).has_field("status"):
		filters["status"] = ["not in", list(terminal_statuses)]
	return filters

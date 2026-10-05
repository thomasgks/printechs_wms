# -*- coding: utf-8 -*-
"""Desk app launcher permission for Printechs WMS."""
from __future__ import annotations

import frappe


def has_app_permission() -> bool:
	"""Show Printechs WMS on the Apps screen for Desk users."""
	if frappe.session.user in ("Administrator",):
		return True
	if frappe.session.user in ("Guest",):
		return False
	if frappe.get_cached_value("User", frappe.session.user, "user_type") == "Website User":
		return False
	return frappe.has_permission("WMS Cycle Count Batch", ptype="read", throw=False)

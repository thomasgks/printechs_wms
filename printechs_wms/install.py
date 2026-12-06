# -*- coding: utf-8 -*-
from __future__ import annotations

import frappe


def after_migrate():
	"""Ensure Printechs WMS appears on Desk after migrate (add_to_apps_screen)."""
	from frappe.desk.doctype.desktop_icon.desktop_icon import create_desktop_icons_from_installed_apps

	create_desktop_icons_from_installed_apps()
	frappe.db.commit()

# -*- coding: utf-8 -*-
"""Inbound auth for WMS API / scheduler calling ERP whitelisted methods."""

from __future__ import annotations

import frappe
from frappe import _
from frappe.utils import cstr


def _inbound_api_secret() -> str | None:
    from printechs_wms.api.wms_integration_settings_util import get_wms_integration_settings

    settings = get_wms_integration_settings()
    secret = settings.get_password("wms_inbound_api_key", raise_exception=False)
    if secret:
        return secret.strip()
    raw = getattr(settings, "wms_inbound_api_key", None)
    return cstr(raw).strip() if raw else None


def validate_wms_inbound_api_key() -> None:
    """
    Require ``X-WMS-Integration-Key`` when WMS Inbound API Key is set in settings.
    No-op when the key is not configured (rely on normal ERP session / API token).
    """
    secret = _inbound_api_secret()
    if not secret:
        return
    header = (frappe.get_request_header("X-WMS-Integration-Key") or "").strip()
    if header != secret:
        frappe.throw(_("Invalid or missing X-WMS-Integration-Key"), frappe.AuthenticationError)


def _try_api_token_login() -> bool:
    """If Authorization: token key:secret is valid, Frappe session is already non-Guest."""
    user = frappe.session.user
    return bool(user and user != "Guest")


def ensure_wms_pull_api_access() -> None:
    """
    Allow logged-in users, Frappe API token users, or Guest with inbound integration key.

    After guest key validation, runs the request as Administrator (read stock docs only).
    """
    if _try_api_token_login():
        return

    secret = _inbound_api_secret()
    if secret:
        header = (frappe.get_request_header("X-WMS-Integration-Key") or "").strip()
        if header == secret:
            frappe.set_user("Administrator")
            return

    if frappe.session.user == "Guest":
        frappe.throw(
            _(
                "Authentication required. Use Authorization token (API key) or "
                "X-WMS-Integration-Key matching WMS Integration Settings."
            ),
            frappe.AuthenticationError,
        )

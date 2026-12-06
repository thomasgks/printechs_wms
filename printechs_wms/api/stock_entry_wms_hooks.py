# -*- coding: utf-8 -*-
"""ERP Stock Entry — WMS floor reversal on cancel; block ERP desk cancel/amend."""

from __future__ import annotations

import frappe
from frappe import _

LEDGER_DT = "WMS Stock Ledger Entry"
_WMS_CANCEL_FLAG = "allow_wms_stock_entry_cancel"


def _erp_desk_cancel_allowed() -> bool:
    return bool(getattr(frappe.flags, _WMS_CANCEL_FLAG, False))


def is_wms_managed_stock_entry(stock_entry_name: str) -> bool:
    """True when this STE has WMS floor ledger activity (desktop / WMS transfer)."""
    name = (stock_entry_name or "").strip()
    if not name:
        return False
    if not frappe.db.exists("DocType", LEDGER_DT):
        return False
    if frappe.db.exists(LEDGER_DT, {"voucher_doctype": "Stock Entry", "voucher_name": name}):
        return True
    if frappe.db.has_column("Stock Entry", "custom_external_ref"):
        ext = frappe.db.get_value("Stock Entry", name, "custom_external_ref")
        if ext and str(ext).strip():
            return True
    remarks = frappe.db.get_value("Stock Entry", name, "remarks") or ""
    if "[EXT:" in remarks or "Push from WMS Desktop" in remarks:
        return True
    return False


def _throw_erp_cancel_blocked():
    frappe.throw(
        _(
            "This Stock Entry is managed by WMS. Cancel or amend it from the WMS desktop, "
            "not from ERPNext."
        ),
        title=_("WMS Stock Entry"),
        exc=frappe.ValidationError,
    )


def validate_stock_entry_wms_policy(doc, method=None):
    """Block Amend from ERP for WMS-managed submitted documents."""
    if not doc or doc.doctype != "Stock Entry":
        return
    if doc.amended_from and is_wms_managed_stock_entry(doc.amended_from):
        _throw_erp_cancel_blocked()


def before_stock_entry_cancel(doc, method=None):
    """Block Cancel from ERP desk; desktop uses cancel_stock_entry_from_wms."""
    if not doc or doc.doctype != "Stock Entry":
        return
    if not is_wms_managed_stock_entry(doc.name):
        return
    if _erp_desk_cancel_allowed():
        return
    _throw_erp_cancel_blocked()


def on_stock_entry_cancel(doc, method=None):
    """
    Reverse WMS Stock Ledger + WMS Stock Balance for this STE.

    Desktop/WMS API should pull after cancel (schedule or manual) to refresh local cache.
    """
    if not doc or doc.doctype != "Stock Entry":
        return

    if not frappe.db.exists("DocType", LEDGER_DT):
        return

    from printechs_wms.api.wms_stock_movement import reverse_wms_movements_for_voucher

    result = reverse_wms_movements_for_voucher(
        "Stock Entry",
        doc.name,
        company=doc.company,
        remarks=_("Stock Entry cancelled — WMS floor reversal"),
    )

    if result.get("ok") and not result.get("skipped"):
        frappe.logger("printechs_wms").info(
            "WMS reversed STE %s: %s line(s)", doc.name, result.get("count") or 0
        )


@frappe.whitelist()
def check_wms_managed_stock_entry(name: str | None = None) -> bool:
    """Desk / client: whether Cancel and Amend should be hidden."""
    return is_wms_managed_stock_entry(name)


@frappe.whitelist(methods=["POST"])
def cancel_stock_entry_from_wms(stock_entry_name: str | None = None):
    """
    Cancel a submitted WMS-managed Stock Entry (desktop / WMS API only).

    Sets bypass flag, runs ERP cancel + WMS floor reversal (on_cancel hook).
    """
    from printechs_wms.api.wms_api_auth import ensure_wms_pull_api_access

    ensure_wms_pull_api_access()

    name = (stock_entry_name or "").strip()
    if not name:
        frappe.throw(_("stock_entry_name is required"))
    if not frappe.db.exists("Stock Entry", name):
        frappe.throw(_("Stock Entry {0} not found").format(name))
    if not is_wms_managed_stock_entry(name):
        frappe.throw(_("Stock Entry {0} is not WMS-managed").format(name))

    doc = frappe.get_doc("Stock Entry", name)
    if doc.docstatus != 1:
        frappe.throw(_("Only submitted Stock Entry can be cancelled (docstatus={0})").format(doc.docstatus))

    setattr(frappe.flags, _WMS_CANCEL_FLAG, True)
    try:
        doc.cancel()
        frappe.db.commit()
    finally:
        setattr(frappe.flags, _WMS_CANCEL_FLAG, False)

    return {
        "ok": True,
        "name": doc.name,
        "docstatus": doc.docstatus,
        "message": _("Stock Entry cancelled and WMS floor stock reversed."),
    }

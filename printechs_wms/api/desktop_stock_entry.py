# -*- coding: utf-8 -*-
from __future__ import annotations

import json
import frappe
from frappe import _
from frappe.utils import nowdate, nowtime, getdate


API_VERSION = "desktop_stock_entry_v5_pick_lines_compat"


def _cstr(v) -> str:
    try:
        return str(v or "").strip()
    except Exception:
        return ""


def _flt(v) -> float:
    try:
        return float(v or 0)
    except Exception:
        return 0.0


def _as_int(v, default=0) -> int:
    try:
        return int(v)
    except Exception:
        return default


def _parse_json_if_str(val, default):
    if val is None:
        return default
    if isinstance(val, str):
        try:
            return json.loads(val)
        except Exception:
            return default
    return val


def _get_payload() -> dict:
    data = dict(frappe.form_dict or {})
    try:
        j = frappe.request.get_json(silent=True)
        if isinstance(j, dict):
            data.update(j)
    except Exception:
        pass

    p = data.get("payload")
    p = _parse_json_if_str(p, None)
    if isinstance(p, dict):
        return p
    return data


def _tag_remarks(remarks: str, external_ref: str) -> str:
    remarks = _cstr(remarks)
    external_ref = _cstr(external_ref)
    if not external_ref:
        return remarks
    tag = f"[EXT:{external_ref}]"
    if tag in remarks:
        return remarks
    return f"{tag} {remarks}".strip()


def _resolve_warehouse(name: str | None, code: str | None) -> str:
    from printechs_wms.api.warehouse import resolve_warehouse_or_throw

    return resolve_warehouse_or_throw(
        name=_cstr(name),
        code=_cstr(code),
        warehouse_name=_cstr(name),
        label=_("Warehouse"),
    )


def _find_existing_by_external_ref(external_ref: str) -> str | None:
    external_ref = _cstr(external_ref)
    if not external_ref:
        return None

    if frappe.db.has_column("Stock Entry", "custom_external_ref"):
        se = frappe.db.get_value("Stock Entry", {"custom_external_ref": external_ref}, "name")
        if se:
            return se

    tag = f"[EXT:{external_ref}]"
    se = frappe.db.get_value("Stock Entry", {"remarks": ["like", f"%{tag}%"]}, "name")
    return se


def _set_if_exists(doc, fieldname: str, value) -> bool:
    try:
        if frappe.get_meta(doc.doctype).has_field(fieldname):
            doc.set(fieldname, value)
            return True
    except Exception:
        pass
    return False


@frappe.whitelist(methods=["POST"])
def create_stock_entry_from_transfer_carton(payload=None):
    """
    Transfer Carton -> Stock Entry (Material Transfer) + Add to Transit
    Fix: custom_receiving_warehouse forced update without timestamp mismatch.
    """
    if payload is None:
        payload = _get_payload()

    payload = _parse_json_if_str(payload, payload)
    if not isinstance(payload, dict):
        frappe.throw(_("payload must be a JSON object"))

    transfer_carton_id = _cstr(payload.get("transfer_carton_id"))
    asn_no = _cstr(payload.get("asn_no"))
    transfer_order = _cstr(payload.get("transfer_order"))

    company = _cstr(payload.get("company"))
    if not company:
        frappe.throw(_("company is required"))

    from printechs_wms.api.wms_stock_movement import ste_summary_items_from_payload

    ste_items = ste_summary_items_from_payload(payload)
    if not ste_items:
        frappe.throw(
            _(
                "items or pick_lines is required. "
                "Send items (one row per SKU) and/or pick_lines (one row per floor pick)."
            )
        )
    items = ste_items

    # Warehouses (name or code)
    from_wh = _resolve_warehouse(payload.get("from_warehouse"), payload.get("from_warehouse_code"))
    to_wh = _resolve_warehouse(payload.get("to_warehouse"), payload.get("to_warehouse_code"))

    receiving_wh = _cstr(payload.get("custom_receiving_warehouse"))
    material_request = _cstr(payload.get("material_request"))
    remarks = _cstr(payload.get("remarks"))
    external_ref = _cstr(payload.get("external_ref"))

    posting_date = payload.get("posting_date") or nowdate()
    posting_time = payload.get("posting_time") or nowtime()
    submit_flag = _as_int(payload.get("submit") if payload.get("submit") is not None else 1, 1)

    # fallback idempotency
    if not external_ref and transfer_carton_id:
        external_ref = f"TC:{transfer_carton_id}"

    # Idempotency
    existing = _find_existing_by_external_ref(external_ref)
    if existing:
        from printechs_wms.api.stock_entry_material_request import ensure_stock_entry_material_request_header
        from printechs_wms.api.wms_stock_movement import reconcile_stock_entry_transfer

        mr_fix = ensure_stock_entry_material_request_header(existing, commit=True)
        wms_fix = reconcile_stock_entry_transfer(existing)
        saved_recv = frappe.db.get_value("Stock Entry", existing, "custom_receiving_warehouse") \
            if frappe.db.has_column("Stock Entry", "custom_receiving_warehouse") else None
        return {
            "ok": True,
            "version": API_VERSION,
            "message": "Already exists (idempotent)",
            "stock_entry_no": existing,
            "external_ref": external_ref or None,
            "material_request_header": mr_fix,
            "saved_custom_receiving_warehouse": saved_recv,
            "wms": wms_fix,
        }

    se = frappe.new_doc("Stock Entry")
    se.company = company
    se.posting_date = getdate(posting_date)
    se.posting_time = posting_time
    se.set_posting_time = 1

    from printechs_wms.utils.wms_document_links import apply_wms_links_to_stock_entry

    apply_wms_links_to_stock_entry(se, payload=payload)

    if external_ref:
        _set_if_exists(se, "custom_external_ref", external_ref)

    se.remarks = _tag_remarks(remarks, external_ref)

    for row in items:
        row = row or {}
        item_code = _cstr(row.get("item_code"))
        qty = _flt(row.get("qty"))
        uom = _cstr(row.get("uom"))
        source_carton = _cstr(row.get("source_carton"))

        if not item_code:
            frappe.throw(_("Item Code missing in item row"))
        if qty <= 0:
            frappe.throw(_("Invalid quantity for item {0}").format(item_code))

        d = se.append("items", {})
        d.item_code = item_code
        d.qty = qty
        if uom:
            d.uom = uom

        d.s_warehouse = from_wh
        d.t_warehouse = to_wh

        if source_carton and hasattr(d, "source_carton"):
            d.source_carton = source_carton

    from printechs_wms.api.stock_entry_material_request import apply_material_request_to_stock_entry
    from printechs_wms.api.wms_stock_movement import (
        resolve_transfer_out_items,
        validate_bin_locations_for_transfer,
        validate_transfer_out_items,
        wms_transfer_carton_risk_hint,
    )

    wms_items, wms_items_source = resolve_transfer_out_items(payload)
    validate_transfer_out_items(wms_items)
    validate_bin_locations_for_transfer(wms_items, from_wh)
    if material_request and not transfer_carton_id:
        frappe.throw(_("transfer_carton_id is required for Material Request dispatch"))

    from printechs_wms.api.stock_entry_mr_transfer import (
        configure_mr_transfer_stock_entry,
        finalize_mr_transfer_stock_entry,
    )

    cfg = configure_mr_transfer_stock_entry(
        se,
        material_request=material_request,
        company=company,
        from_warehouse=from_wh,
        to_warehouse=to_wh,
        receiving_warehouse=receiving_wh,
        items=items,
        payload=payload,
    )
    mr_link = cfg.get("material_request") or {}

    se.insert(ignore_permissions=True)

    # ✅ Force write receiving warehouse WITHOUT touching modified timestamp
    # This avoids TimestampMismatchError during submit.
    if receiving_wh and frappe.db.has_column("Stock Entry", "custom_receiving_warehouse"):
        frappe.db.set_value(
            "Stock Entry",
            se.name,
            "custom_receiving_warehouse",
            receiving_wh,
            update_modified=False
        )

    from printechs_wms.api.wms_stock_movement import apply_transfer_out

    wms_result = apply_transfer_out(
        company=company,
        from_warehouse=from_wh,
        items=wms_items,
        voucher_doctype="Stock Entry",
        voucher_name=se.name,
        external_ref=external_ref or se.name,
        remarks=se.remarks,
        strict_location=True,
        material_request=material_request,
        allow_historical=True,
    )
    wms_result["wms_items_source"] = wms_items_source
    wms_result["wms_line_count"] = len(wms_items or [])
    wms_warning = wms_transfer_carton_risk_hint(payload, wms_items_source)

    if submit_flag and se.docstatus == 0:
        finalize_mr_transfer_stock_entry(se.name)
        se.reload()
        se.submit()

    saved_recv = frappe.db.get_value("Stock Entry", se.name, "custom_receiving_warehouse") \
        if frappe.db.has_column("Stock Entry", "custom_receiving_warehouse") else None

    return {
        "ok": True,
        "version": API_VERSION,
        "message": "Created transfer carton -> transit Stock Entry",
        "stock_entry_no": se.name,
        "docstatus": se.docstatus,
        "submitted": bool(se.docstatus == 1),
        "external_ref": external_ref or None,
        "material_request": (mr_link or {}).get("material_request") or material_request or None,
        "material_request_header": mr_link,
        "wms": wms_result,
        "wms_warning": wms_warning,
        "resolved": {
            "from_warehouse": from_wh,
            "to_warehouse": to_wh,
        },
        "reference": {
            "transfer_carton_id": transfer_carton_id or None,
            "asn_no": asn_no or None,
            "transfer_order": transfer_order or None,
        },
        "payload_custom_receiving_warehouse": receiving_wh or None,
        "saved_custom_receiving_warehouse": saved_recv,
    }
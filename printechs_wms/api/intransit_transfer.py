# -*- coding: utf-8 -*-
from __future__ import annotations

import json
import frappe
from frappe import _
from frappe.utils import nowdate, nowtime, getdate, flt
from erpnext.stock.doctype.stock_entry.stock_entry import make_stock_in_entry

API_VERSION = "1.1.0_historical_push"

# -------------------------------------------------------------------
# Helpers
# -------------------------------------------------------------------
def _cstr(x) -> str:
    if x is None:
        return ""
    if isinstance(x, str):
        return x.strip()
    return str(x).strip()


def _as_int(v, default=0) -> int:
    try:
        if v is None:
            return int(default)
        if isinstance(v, bool):
            return 1 if v else 0
        s = str(v).strip().lower()
        if s in ("true", "yes", "y", "1", "t", "on"):
            return 1
        if s in ("false", "no", "n", "0", "f", "off"):
            return 0
        return int(float(s))
    except Exception:
        return int(default)


def _safe_json_body():
    """Reads JSON body if present. Returns dict or None."""
    try:
        data = getattr(frappe.request, "data", None)  # type: ignore
        if not data:
            return None
        if isinstance(data, (bytes, bytearray)):
            data = data.decode("utf-8", "ignore")
        data = (data or "").strip()
        if not data:
            return None
        return json.loads(data)
    except Exception:
        return None


def _get_payload():
    """
    Desktop / Postman may send:
      - payload as JSON body
      - payload as form field 'payload' (stringified JSON)
      - plain form fields directly
    """
    from printechs_wms.api.stock_balance_apply_moves import _merge_nested_payload

    body = _safe_json_body()
    if isinstance(body, dict):
        if isinstance(body.get("payload"), dict):
            return _merge_nested_payload(body["payload"])
        return _merge_nested_payload(body)

    fd = dict(getattr(frappe, "form_dict", {}) or {})
    if "payload" in fd and fd.get("payload"):
        try:
            p = fd.get("payload")
            if isinstance(p, str):
                return _merge_nested_payload(frappe.parse_json(p))
            if isinstance(p, dict):
                return _merge_nested_payload(p)
        except Exception:
            pass

    return _merge_nested_payload(fd)


def _apply_transfer_in_wms_floor(receipt_doc, in_transit_se: str, payload: dict, receiving_warehouse: str):
    from printechs_wms.api.stock_balance_apply_moves import apply_wms_floor_for_transfer_in_receipt

    if not _as_int(_get_first(payload, "apply_wms_floor", default=1), 1):
        return {
            "ok": True,
            "skipped": True,
            "reason": "apply_wms_floor_disabled",
            "message": _("WMS floor auto-apply disabled (apply_wms_floor=0)."),
        }
    return apply_wms_floor_for_transfer_in_receipt(
        receipt_doc, in_transit_se, payload, receiving_warehouse
    )


def _get_first(payload: dict, *keys, default=None):
    for k in keys:
        if k in payload and payload.get(k) not in (None, ""):
            return payload.get(k)
    return default


def _has_column(doctype: str, fieldname: str) -> bool:
    try:
        return bool(frappe.db.has_column(doctype, fieldname))
    except Exception:
        return False


def _tag_remarks(existing: str, external_ref: str) -> str:
    existing = (existing or "").strip()
    if not external_ref:
        return existing
    marker = f"[EXTREF:{external_ref}]"
    if marker in existing:
        return existing
    return (existing + "\n" + marker).strip() if existing else marker


def _ensure_receipt_link(receipt_doc, in_transit_se: str):
    """
    Store idempotency/link back to the in-transit Stock Entry.

    Preferred:
      - custom_in_transit_stock_entry (custom field on Stock Entry)
      - in_transit_stock_entry       (custom field on Stock Entry)

    Fallback:
      - tag in remarks: [InTransitSE:<name>]
    """
    if hasattr(receipt_doc, "custom_in_transit_stock_entry"):
        receipt_doc.custom_in_transit_stock_entry = in_transit_se
        return
    if hasattr(receipt_doc, "in_transit_stock_entry"):
        receipt_doc.in_transit_stock_entry = in_transit_se
        return

    tag = f"[InTransitSE:{in_transit_se}]"
    existing = (receipt_doc.remarks or "").strip()
    if tag not in existing:
        receipt_doc.remarks = (existing + "\n" + tag).strip() if existing else tag


def _find_existing_by_external_ref(external_ref: str) -> str | None:
    """Idempotency for create_material_transfer_add_to_transit."""
    if not external_ref:
        return None

    if _has_column("Stock Entry", "custom_external_ref"):
        se = frappe.db.get_value(
            "Stock Entry",
            {"custom_external_ref": external_ref, "docstatus": ["!=", 2]},
            "name",
        )
        if se:
            return se

    marker = f"[EXTREF:{external_ref}]"
    se = frappe.db.get_value(
        "Stock Entry",
        {"docstatus": ["!=", 2], "remarks": ["like", f"%{marker}%"]},
        "name",
    )
    return se or None


def _resolve_mr_item_name(material_request: str, item_code: str) -> str | None:
    from printechs_wms.api.stock_entry_material_request import resolve_mr_item_name

    return resolve_mr_item_name(material_request, item_code)


# -------------------------
# MISSING FUNCTIONS (FIX)
# -------------------------
def _find_existing_receipt(in_transit_se: str) -> str | None:
    """
    Idempotency for end_transit_create_receipt:
    Return existing receipt Stock Entry name if already created for this in-transit SE.
    """
    if not in_transit_se:
        return None

    se = frappe.db.get_value(
        "Stock Entry",
        {"outgoing_stock_entry": in_transit_se, "docstatus": ["!=", 2]},
        "name",
    )
    if se:
        return se

    # Prefer explicit link fields on Stock Entry
    if _has_column("Stock Entry", "custom_in_transit_stock_entry"):
        se = frappe.db.get_value(
            "Stock Entry",
            {"custom_in_transit_stock_entry": in_transit_se, "docstatus": ["!=", 2]},
            "name",
        )
        if se:
            return se

    if _has_column("Stock Entry", "in_transit_stock_entry"):
        se = frappe.db.get_value(
            "Stock Entry",
            {"in_transit_stock_entry": in_transit_se, "docstatus": ["!=", 2]},
            "name",
        )
        if se:
            return se

    # Fallback: marker in remarks
    tag = f"[InTransitSE:{in_transit_se}]"
    se = frappe.db.get_value(
        "Stock Entry",
        {"docstatus": ["!=", 2], "remarks": ["like", f"%{tag}%"]},
        "name",
    )
    return se or None


def _detect_transit_source_warehouse(in_se_doc) -> str:
    """
    Source warehouse for receipt = the transit warehouse used in in-transit SE.
    Best effort:
      - header to_warehouse (if exists)
      - first item.t_warehouse
    """
    to_wh = _cstr(getattr(in_se_doc, "to_warehouse", ""))
    if to_wh:
        return to_wh

    try:
        if in_se_doc.items and in_se_doc.items[0].get("t_warehouse"):
            return _cstr(in_se_doc.items[0].get("t_warehouse"))
    except Exception:
        pass

    return ""


def _create_receipt_from_intransit(in_transit_se: str, receiving_warehouse: str, payload: dict):
    """
    Create receipt Stock Entry that moves stock:
      Transit Warehouse  -> Receiving Warehouse

    Uses ERPNext's standard in-transit linkage so the source entry's
    per_transferred reaches 100% and the End Transit button is hidden.
    """
    in_se = frappe.get_doc("Stock Entry", in_transit_se)

    if int(in_se.docstatus or 0) != 1:
        frappe.throw(_("In-transit Stock Entry must be submitted: {0}").format(in_transit_se))

    if not in_se.items:
        frappe.throw(_("In-transit Stock Entry has no items: {0}").format(in_transit_se))

    if flt(in_se.per_transferred) >= 100:
        existing = _find_existing_receipt(in_transit_se)
        if existing:
            return frappe.get_doc("Stock Entry", existing)
        frappe.throw(_("In-transit Stock Entry is already fully received: {0}").format(in_transit_se))

    receipt = make_stock_in_entry(in_transit_se)
    if isinstance(receipt, dict):
        receipt = frappe.get_doc(receipt)

    if not receipt.items:
        existing = _find_existing_receipt(in_transit_se)
        if existing:
            return frappe.get_doc("Stock Entry", existing)
        frappe.throw(_("No pending quantity left to receive for {0}").format(in_transit_se))

    transit_wh = _detect_transit_source_warehouse(in_se)
    receipt.posting_date = getdate(_get_first(payload, "posting_date", default=None) or nowdate())
    receipt.posting_time = _get_first(payload, "posting_time", default=None) or nowtime()
    receipt.set_posting_time = 1

    base_remarks = _cstr(_get_first(payload, "remarks", default="")) or _cstr(in_se.remarks)
    receipt.remarks = (base_remarks or "").strip()

    if hasattr(receipt, "from_warehouse") and transit_wh:
        receipt.from_warehouse = transit_wh
    if hasattr(receipt, "to_warehouse"):
        receipt.to_warehouse = receiving_warehouse

    for row in receipt.items:
        row.t_warehouse = receiving_warehouse

    _ensure_receipt_link(receipt, in_transit_se)

    from printechs_wms.api.stock_entry_material_request import sync_receipt_material_request_from_in_transit

    sync_receipt_material_request_from_in_transit(receipt, in_transit_se)

    from printechs_wms.utils.wms_document_links import apply_wms_links_to_stock_entry

    apply_wms_links_to_stock_entry(
        receipt,
        asn_no=getattr(in_se, "custom_wms_asn", None),
        transfer_order=getattr(in_se, "custom_wms_transfer_order", None),
        purchase_receipt=getattr(in_se, "custom_wms_purchase_receipt", None),
        payload=payload,
    )

    receipt.insert(ignore_permissions=True)

    auto_submit = _as_int(_get_first(payload, "submit", default=1), 1)
    if auto_submit and receipt.docstatus == 0:
        receipt.submit()

    return receipt


# -------------------------------------------------------------------
# API: Create transfer to Goods In Transit (and link MR)
# -------------------------------------------------------------------
@frappe.whitelist(methods=["POST"])
def create_material_transfer_add_to_transit(payload=None):
    """
    Create Stock Entry (Material Transfer) from from_warehouse -> to_warehouse (Goods In Transit)
    and link it against a Material Request.

    Expected payload JSON:
    {
      "company": "...",
      "from_warehouse": "...",
      "to_warehouse": "Goods In Transit - ...",
      "custom_receiving_warehouse": "...",   # stored for next step receipt (optional)
      "material_request": "MAT-MR-....",      # OPTIONAL, but recommended
      "remarks": "...",
      "posting_date": "YYYY-MM-DD" (optional)
      "posting_time": "HH:MM:SS" (optional)
      "submit": 1 (default 1)
      "external_ref": "WMS-UUID-..." (optional but recommended for idempotency)
      "items": [
        {"item_code":"108226","qty":6,"bin_location":"L001-...","carton_id":"CNWH12345","material_request_item":"<rowname optional>"}
      ]
    }
    """
    if payload is None:
        payload = _get_payload()
    if not isinstance(payload, dict):
        frappe.throw(_("Invalid payload"))

    company = _cstr(payload.get("company"))
    from_wh = _cstr(payload.get("from_warehouse"))
    to_wh = _cstr(payload.get("to_warehouse"))
    receiving_wh = _cstr(payload.get("custom_receiving_warehouse"))
    remarks = _cstr(payload.get("remarks"))
    material_request = _cstr(payload.get("material_request"))
    external_ref = _cstr(payload.get("external_ref"))

    items = payload.get("items") or []
    if not company:
        frappe.throw(_("company is required"))
    if not from_wh:
        frappe.throw(_("from_warehouse is required"))
    if not to_wh:
        frappe.throw(_("to_warehouse is required"))
    if not items or not isinstance(items, list):
        frappe.throw(_("items is required and must be a list"))

    # Optional idempotency
    existing = _find_existing_by_external_ref(external_ref)
    if existing:
        from printechs_wms.api.stock_entry_material_request import ensure_stock_entry_material_request_header
        from printechs_wms.api.wms_stock_movement import reconcile_stock_entry_transfer

        mr_fix = ensure_stock_entry_material_request_header(existing, commit=True)
        return {
            "ok": True,
            "version": API_VERSION,
            "message": "Already exists (idempotent)",
            "stock_entry": existing,
            "material_request_header": mr_fix,
            "wms": reconcile_stock_entry_transfer(existing),
        }

    se = frappe.new_doc("Stock Entry")
    se.stock_entry_type = "Material Transfer"
    se.company = company
    se.posting_date = getdate(payload.get("posting_date") or nowdate())
    se.posting_time = payload.get("posting_time") or nowtime()
    se.set_posting_time = 1

    from printechs_wms.utils.wms_document_links import apply_wms_links_to_stock_entry

    apply_wms_links_to_stock_entry(se, payload=payload)

    # header warehouses if they exist
    if hasattr(se, "from_warehouse"):
        se.from_warehouse = from_wh
    if hasattr(se, "to_warehouse"):
        se.to_warehouse = to_wh

    se.remarks = _tag_remarks(remarks, external_ref)

    # Store receiving warehouse for later receipt step (if you have this custom field)
    if receiving_wh and hasattr(se, "custom_receiving_warehouse"):
        se.custom_receiving_warehouse = receiving_wh

    # Optional: store external_ref in custom field if exists
    if external_ref and hasattr(se, "custom_external_ref"):
        se.custom_external_ref = external_ref

    # ✅ flag as in-transit transfer (set once, not inside loop)
    if hasattr(se, "add_to_transit"):
        se.add_to_transit = 1

    for row in items:
        if not isinstance(row, dict):
            frappe.throw(_("Each item must be an object"))

        item_code = _cstr(row.get("item_code"))
        qty = float(row.get("qty") or 0)

        if not item_code:
            frappe.throw(_("item_code is required in items"))
        if qty <= 0:
            frappe.throw(_("qty must be > 0 for item {0}").format(item_code))

        d = se.append("items", {})
        d.item_code = item_code
        d.qty = qty

        # Warehouses per line (important!)
        d.s_warehouse = from_wh
        d.t_warehouse = to_wh

        # Line MR linking handled centrally below (header + lines).

    from printechs_wms.api.stock_entry_material_request import apply_material_request_to_stock_entry
    from printechs_wms.api.wms_stock_movement import validate_transfer_out_items

    validate_transfer_out_items(items)

    mr_link = apply_material_request_to_stock_entry(se, material_request, items)

    se.insert(ignore_permissions=True)

    from printechs_wms.api.wms_stock_movement import apply_transfer_out

    wms_result = apply_transfer_out(
        company=company,
        from_warehouse=from_wh,
        items=items,
        voucher_doctype="Stock Entry",
        voucher_name=se.name,
        external_ref=external_ref or se.name,
        remarks=se.remarks,
        strict_location=True,
        material_request=material_request,
        allow_historical=True,
    )

    auto_submit = _as_int(payload.get("submit") if payload.get("submit") is not None else 1, 1)
    if auto_submit and se.docstatus == 0:
        se.submit()

    return {
        "ok": True,
        "version": API_VERSION,
        "stock_entry": se.name,
        "docstatus": se.docstatus,
        "message": "Created transfer to transit",
        "receiving_warehouse": receiving_wh or None,
        "material_request": (mr_link or {}).get("material_request") or material_request or None,
        "material_request_header": mr_link,
        "external_ref": external_ref or None,
        "wms": wms_result,
    }


# -------------------------------------------------------------------
# API: End Transit -> Create Receipt
# -------------------------------------------------------------------
@frappe.whitelist(methods=["POST", "GET"])
def end_transit_create_receipt(payload=None):
    """
    Endpoint:
      printechs_wms.api.intransit_transfer.end_transit_create_receipt

    Required behavior to stop duplicates:
      1) Must return created/existing receipt Stock Entry name in message.name
      2) Must be idempotent (return existing receipt if already created)

    Required input:
      - in_transit_stock_entry (or accepted aliases)
      - receiving_warehouse OR custom_receiving_warehouse (or fallback from Stock Entry)

    Accepted in-transit SE keys:
      - in_transit_stock_entry
      - in_transit_se
      - stock_entry
      - stock_entry_no
      - transfer_in_stock_entry

    Accepted receiving warehouse keys:
      - receiving_warehouse
      - custom_receiving_warehouse
      - to_warehouse
      - target_warehouse

    ERP receipt never uses bin_location / location_id / carton_id on item lines (quantities come from
    the in-transit Stock Entry). After submit, WMS floor is applied automatically from the same payload
    when lines include carton_id (optional location_id or header default_location_id).
    Set apply_wms_floor=0 to skip WMS. No separate apply_wms_stock_moves call is required for transfer-in.
    """
    p = payload if isinstance(payload, dict) else None
    if p is None:
        p = _get_payload()
    if isinstance(p, str):
        p = frappe.parse_json(p)

    in_transit_se = _cstr(
        _get_first(
            p,
            "in_transit_stock_entry",
            "in_transit_se",
            "stock_entry",
            "stock_entry_no",
            "transfer_in_stock_entry",
        )
    )

    if not in_transit_se:
        frappe.throw(_("in_transit_stock_entry is required"))

    receiving_warehouse = _cstr(
        _get_first(
            p,
            "receiving_warehouse",
            "custom_receiving_warehouse",
            "to_warehouse",
            "target_warehouse",
        )
    )

    # Fallback: read from in-transit Stock Entry custom field if present
    if not receiving_warehouse:
        se_doc = frappe.get_doc("Stock Entry", in_transit_se)
        receiving_warehouse = _cstr(getattr(se_doc, "custom_receiving_warehouse", ""))

    if not receiving_warehouse:
        frappe.throw(_("receiving_warehouse is required (send receiving_warehouse or custom_receiving_warehouse)"))

    # IDEMPOTENCY
    existing = _find_existing_receipt(in_transit_se)
    if existing:
        from printechs_wms.api.stock_entry_material_request import ensure_stock_entry_material_request_header

        ensure_stock_entry_material_request_header(existing, source_name=in_transit_se, commit=True)
        ensure_stock_entry_material_request_header(in_transit_se, commit=True)
        receipt_doc = frappe.get_doc("Stock Entry", existing)
        wms_result = _apply_transfer_in_wms_floor(receipt_doc, in_transit_se, p, receiving_warehouse)
        if wms_result and wms_result.get("ok") and not wms_result.get("skipped"):
            frappe.db.commit()
        return {
            "ok": True,
            "api_version": API_VERSION,
            "status": "exists",
            "message": {"name": existing},  # ✅ Desktop reads this
            "data": {"name": existing},
            "receipt_stock_entry": existing,
            "wms": wms_result,
        }

    # Create new receipt (ERP only — bin/carton on payload items are ignored for Stock Entry)
    receipt_doc = _create_receipt_from_intransit(in_transit_se, receiving_warehouse, p)

    wms_result = _apply_transfer_in_wms_floor(receipt_doc, in_transit_se, p, receiving_warehouse)
    if wms_result and wms_result.get("ok") and not wms_result.get("skipped"):
        frappe.db.commit()

    return {
        "ok": True,
        "api_version": API_VERSION,
        "status": "created",
        "message": {"name": receipt_doc.name},  # ✅ Desktop reads this
        "data": {"name": receipt_doc.name},
        "stock_entry": receipt_doc.name,
        "receipt_stock_entry": receipt_doc.name,
        "wms": wms_result,
    }
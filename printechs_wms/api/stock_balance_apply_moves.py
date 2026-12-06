# -*- coding: utf-8 -*-
"""Apply WMS floor stock moves from desktop (bin + carton required)."""

from __future__ import annotations

import json
import re

import frappe
from frappe import _
from frappe.utils import cint, cstr, flt

from printechs_wms.api.stock_balance_indexes import normalize_stock_balance_warehouse
from printechs_wms.api.wms_stock_movement import (
    apply_line_movement,
    normalize_in_line,
    resolve_bin_location,
    validate_bin_locations_for_transfer,
)

BIN_LOCATION_DT = "WMS Bin Location"
LEDGER_DT = "WMS Stock Ledger Entry"


def _merge_nested_payload(payload: dict) -> dict:
    """Desktop often nests transfer-in header under transferIn / transfer_in / data."""
    out = dict(payload)
    for key in ("payload", "data", "kwargs", "transfer_in", "transferIn", "transfer", "header", "context"):
        nested = payload.get(key)
        if isinstance(nested, dict):
            out.update(nested)
    return out


def _parse_payload(payload=None) -> dict:
    if isinstance(payload, str):
        try:
            payload = json.loads(payload)
        except Exception:
            payload = {}
    if payload is None:
        payload = dict(frappe.form_dict or {})
        body = frappe.request.get_json(silent=True) if getattr(frappe, "request", None) else None
        if isinstance(body, dict):
            payload.update(body)
    if isinstance(payload, dict):
        payload = _merge_nested_payload(payload)
        inner = payload.get("payload")
        if isinstance(inner, dict):
            payload = _merge_nested_payload({**payload, **inner})
    return payload if isinstance(payload, dict) else {}


_MOVE_LIST_KEYS = (
    "moves",
    "items",
    "lines",
    "floor_moves",
    "stock_moves",
    "item_lines",
    "itemLines",
    "transfer_in_lines",
    "transferInLines",
    "details",
    "received_lines",
    "receivedLines",
)


def _parse_moves(payload: dict) -> list[dict]:
    for key in _MOVE_LIST_KEYS:
        raw = payload.get(key)
        if raw is None:
            continue
        if isinstance(raw, str):
            try:
                raw = json.loads(raw)
            except Exception:
                continue
        if isinstance(raw, list) and raw:
            return [r for r in raw if isinstance(r, dict)]
    return []


_STE_NAME_RE = re.compile(r"MAT-STE-\d{4}-\d+", re.IGNORECASE)


def _discover_ste_names_in_value(value, depth: int = 0, out: list | None = None) -> list[str]:
    if out is None:
        out = []
    if depth > 6:
        return out
    if isinstance(value, str):
        for match in _STE_NAME_RE.finditer(value):
            name = _normalize_stock_entry_name(match.group(0))
            if name and name not in out:
                out.append(name)
    elif isinstance(value, dict):
        for v in value.values():
            _discover_ste_names_in_value(v, depth + 1, out)
    elif isinstance(value, list):
        for v in value:
            _discover_ste_names_in_value(v, depth + 1, out)
    return out


def _pick_voucher_ste_from_discovery(candidates: list[str], payload: dict) -> str:
    if not candidates:
        return ""
    existing = [c for c in candidates if frappe.db.exists("Stock Entry", c)]
    if not existing:
        return candidates[0]

    # Prefer explicit receipt / in-transit keys from desktop header.
    for key in ("receipt_stock_entry", "erp_receipt", "erpReceiptStockEntry", "receiptStockEntry"):
        val = _normalize_stock_entry_name(cstr(payload.get(key)))
        if val in existing:
            return val
    for key in ("in_transit_stock_entry", "transfer_in_id", "transferInStockEntry", "inTransitStockEntry"):
        val = _normalize_stock_entry_name(cstr(payload.get(key)))
        if val in existing:
            return val

    receipts = [
        c
        for c in existing
        if frappe.db.get_value("Stock Entry", c, "outgoing_stock_entry")
    ]
    if receipts:
        return receipts[0]

    in_transit = [
        c
        for c in existing
        if int(frappe.db.get_value("Stock Entry", c, "add_to_transit") or 0) == 1
    ]
    if in_transit:
        return in_transit[0]
    return existing[0]


def _payload_default_location(payload: dict, warehouse: str | None) -> str:
    for key in (
        "default_location_id",
        "default_location",
        "location_id",
        "putaway_location",
        "putaway_location_id",
        "target_location",
        "target_location_id",
        "bin_location",
        "bin",
    ):
        loc = cstr(payload.get(key)).strip()
        if loc:
            return loc
    wh = normalize_stock_balance_warehouse(warehouse)
    if wh:
        rows = frappe.get_all(
            "WMS Stock Balance",
            filters={"warehouse": wh},
            fields=["location"],
            order_by="modified desc",
            limit_page_length=1,
        )
        if rows and rows[0].get("location"):
            return cstr(rows[0]["location"])
    return ""


def _enrich_moves_from_payload(payload: dict, moves: list[dict], warehouse: str | None) -> list[dict]:
    default_loc = _payload_default_location(payload, warehouse)
    enriched = []
    for raw in moves:
        if not isinstance(raw, dict):
            continue
        row = dict(raw)
        if not cstr(row.get("location_id") or row.get("bin_location") or row.get("location")).strip():
            if default_loc:
                row["location_id"] = default_loc
        enriched.append(row)
    return enriched


_VOUCHER_STE_KEYS = (
    "voucher_name",
    "stock_entry",
    "stock_entry_name",
    "stock_entry_no",
    "in_transit_stock_entry",
    "transfer_in_stock_entry",
    "in_transit_se",
    "in_transit_stock_entry_no",
    "transfer_in_id",
    "transfer_in_stock_entry_no",
    "transfer_in_no",
    "receipt_stock_entry",
    "receipt_stock_entry_name",
    "erp_receipt",
    "erp_receipt_stock_entry",
    "receiving_stock_entry",
    "stockEntry",
    "stockEntryName",
    "stockEntryNo",
    "inTransitStockEntry",
    "transferInStockEntry",
    "receiptStockEntry",
    "erpReceiptStockEntry",
    "voucherName",
    "erp_receipt_name",
    "mat_ste",
    "mat_ste_no",
    "transfer_in_stock_entry_name",
    "in_transit_stock_entry_name",
    "erpReceipt",
    "inTransitStockEntryName",
    "transferInNumber",
    "transfer_in_number",
    "document_name",
    "reference_name",
    "reference_no",
    "erp_receipt_no",
    "in_transit_no",
)


def _receipt_stock_entry_for_in_transit(in_transit_se: str) -> str | None:
    if not in_transit_se:
        return None
    return frappe.db.get_value(
        "Stock Entry",
        {"outgoing_stock_entry": in_transit_se, "docstatus": ["!=", 2]},
        "name",
    )


def _normalize_stock_entry_name(raw: str) -> str:
    """Accept full STE name or desktop shorthand (e.g. 22047 -> MAT-STE-2026-22047)."""
    name = cstr(raw).strip()
    if not name:
        return ""
    if frappe.db.exists("Stock Entry", name):
        return name
    tail = name
    for prefix in ("MAT-STE-2026-", "MAT-STE-"):
        if name.startswith(prefix):
            tail = name[len(prefix) :]
            break
    digits = tail.replace("-", "").strip()
    if digits.isdigit():
        for candidate in (
            f"MAT-STE-2026-{digits}",
            f"MAT-STE-{digits}",
            name,
        ):
            if frappe.db.exists("Stock Entry", candidate):
                return candidate
    return name


def _voucher_candidate_from_dict(data: dict) -> str:
    for key in _VOUCHER_STE_KEYS:
        val = cstr(data.get(key)).strip()
        if val:
            return val
    return ""


def _voucher_from_payload(payload: dict) -> tuple[str, str]:
    vdt = cstr(
        payload.get("voucher_doctype")
        or payload.get("doctype")
        or "Stock Entry"
    ).strip()

    vname = _voucher_candidate_from_dict(payload)
    if not vname:
        for raw in _parse_moves(payload):
            if isinstance(raw, dict):
                vname = _voucher_candidate_from_dict(raw)
                if vname:
                    break

    if not vname:
        discovered = _discover_ste_names_in_value(payload)
        vname = _pick_voucher_ste_from_discovery(discovered, payload)

    if not vname:
        frappe.log_error(
            title="apply_wms_stock_moves missing voucher",
            message=json.dumps(
                {k: payload.get(k) for k in sorted(payload.keys()) if k not in ("moves", "items", "lines")},
                default=str,
            )[:2000],
        )
        frappe.throw(
            _(
                "voucher_name or stock_entry (in-transit / transfer-in ref) is required. "
                "Send in_transit_stock_entry, transfer_in_id, receipt_stock_entry, or stock_entry."
            )
        )

    vname = _normalize_stock_entry_name(vname)

    if cint(payload.get("prefer_receipt_voucher", 1)) and frappe.db.exists("Stock Entry", vname):
        se = frappe.get_doc("Stock Entry", vname)
        if int(getattr(se, "add_to_transit", 0) or 0) == 1:
            receipt = _receipt_stock_entry_for_in_transit(vname)
            if receipt:
                vname = receipt
        elif not se.get("outgoing_stock_entry"):
            receipt = _receipt_stock_entry_for_in_transit(vname)
            if receipt:
                vname = receipt

    vname = _normalize_stock_entry_name(vname)
    return vdt, vname


def _normalize_move_row(raw: dict) -> dict:
    line = normalize_in_line(raw)
    item_code = line["item_code"] or cstr(raw.get("itemCode") or raw.get("ItemCode")).strip()
    qty = flt(line["qty"] or raw.get("received_qty") or raw.get("receivedQty") or raw.get("ReceivedQty"))
    loc = line["location"] or cstr(
        raw.get("location_id") or raw.get("bin_location") or raw.get("bin") or raw.get("locationId")
    ).strip()
    carton = line["carton"] or cstr(raw.get("carton_id") or raw.get("carton") or raw.get("cartonId")).strip()
    return {
        "item_code": item_code,
        "qty": qty,
        "location": loc,
        "carton": carton or None,
        "warehouse": cstr(raw.get("warehouse") or raw.get("warehouse_name")).strip() or None,
    }


def _floor_in_already_applied(voucher_doctype: str, voucher_name: str, item_code: str, location: str, carton: str) -> bool:
    prefix = f"{voucher_name}:FLOOR:IN:{item_code}:{location}:{carton or ''}:"
    return bool(
        frappe.db.sql(
            """
            SELECT 1 FROM `tabWMS Stock Ledger Entry`
            WHERE voucher_doctype = %s AND voucher_name = %s
              AND item_code = %s AND IFNULL(wms_txn_id, '') LIKE %s
            LIMIT 1
            """,
            (voucher_doctype, voucher_name, item_code, prefix + "%"),
        )
    )


def _take_from_empty_carton_row(
    *,
    company,
    warehouse,
    item_code,
    location,
    qty,
    voucher_doctype,
    voucher_name,
    txn_suffix: str,
    remarks,
) -> dict | None:
    """Reduce qty on same location with empty carton (receipt placeholder)."""
    row = frappe.db.get_value(
        "WMS Stock Balance",
        {
            "company": company,
            "warehouse": warehouse,
            "item_code": item_code,
            "location": location,
            "carton": ["in", ["", None]],
        },
        ["name", "qty"],
        as_dict=True,
    )
    if not row or flt(row.qty) < qty - 1e-9:
        return None
    txn_id = f"{voucher_name}:FLOOR:OUT_EMPTY:{item_code}:{location}:{txn_suffix}"
    if frappe.db.exists(LEDGER_DT, {"wms_txn_id": txn_id}):
        return {"skipped": True, "txn_id": txn_id}
    return apply_line_movement(
        company=company,
        warehouse=warehouse,
        item_code=item_code,
        location=location,
        carton=None,
        qty_delta=-qty,
        event_type="Transfer",
        voucher_doctype=voucher_doctype,
        voucher_name=voucher_name,
        txn_id=txn_id,
        remarks=remarks,
    )


def wms_items_have_floor_detail(items) -> bool:
    """True when every positive qty line includes bin location and carton."""
    if not items:
        return False
    for raw in items:
        if not isinstance(raw, dict):
            continue
        row = _normalize_move_row(raw)
        if not row["item_code"] or row["qty"] <= 0:
            continue
        if not row["location"] or not row["carton"]:
            return False
    return True


def _floor_move_lines_from_payload(payload: dict, warehouse: str | None) -> list[dict]:
    """Lines with carton_id suitable for post-receipt WMS floor (location may come from header default)."""
    p = _merge_nested_payload(payload if isinstance(payload, dict) else {})
    wh = normalize_stock_balance_warehouse(warehouse)
    raw_moves = _parse_moves(p)
    if not raw_moves:
        raw_moves = [r for r in (p.get("items") or []) if isinstance(r, dict)]
    enriched = _enrich_moves_from_payload(p, raw_moves, wh)
    out = []
    for raw in enriched:
        row = _normalize_move_row(raw)
        if not row["item_code"] or row["qty"] <= 0 or not row["carton"]:
            continue
        line = dict(raw)
        line["item_code"] = row["item_code"]
        line["qty"] = row["qty"]
        if row["location"]:
            line["location_id"] = row["location"]
        line["carton_id"] = row["carton"]
        out.append(line)
    return out


def apply_wms_floor_for_transfer_in_receipt(
    receipt_doc,
    in_transit_se: str,
    payload: dict | None,
    receiving_warehouse: str,
) -> dict:
    """
    After ERP in-transit receipt is submitted, post WMS bin+carton from the same desktop payload.
    ERP Stock Entry never receives location/carton; this is the only transfer-in floor step.
    """
    from printechs_wms.api.wms_stock_movement import ledger_applied_for_voucher

    voucher_name = receipt_doc.name
    if ledger_applied_for_voucher("Stock Entry", voucher_name):
        return {"ok": True, "skipped": True, "reason": "ledger_exists", "voucher_name": voucher_name}

    p = _merge_nested_payload(payload if isinstance(payload, dict) else {})
    wh = normalize_stock_balance_warehouse(
        receiving_warehouse
        or p.get("warehouse")
        or p.get("receiving_warehouse")
        or p.get("custom_receiving_warehouse")
    )
    floor_moves = _floor_move_lines_from_payload(p, wh)
    if not floor_moves:
        return {
            "ok": True,
            "skipped": True,
            "reason": "no_carton_lines",
            "message": _("Receipt posted; send item lines with carton_id (and optional location) for WMS floor."),
        }

    floor_payload = {
        **p,
        "company": receipt_doc.company,
        "warehouse": wh,
        "receiving_warehouse": wh,
        "in_transit_stock_entry": in_transit_se,
        "receipt_stock_entry": voucher_name,
        "stock_entry": voucher_name,
        "prefer_receipt_voucher": 1,
        "moves": floor_moves,
        "remarks": cstr(p.get("remarks") or receipt_doc.remarks),
    }
    return apply_wms_stock_moves_payload(floor_payload)


def apply_wms_stock_moves_payload(payload: dict | None = None) -> dict:
    """
    Post WMS floor qty at bin + carton (desktop Push floor stock to ERP).

    Each move requires item_code, qty, location (bin), and carton.
    Moves qty from empty-carton row at the same bin when present, then adds to target carton.
    """
    payload = _parse_payload(payload)

    company = cstr(payload.get("company") or frappe.defaults.get_user_default("Company")).strip()
    if not company:
        frappe.throw(_("company is required"))

    warehouse = normalize_stock_balance_warehouse(
        payload.get("warehouse")
        or payload.get("to_warehouse")
        or payload.get("warehouse_name")
        or payload.get("receiving_warehouse")
        or payload.get("custom_receiving_warehouse")
    )
    if not warehouse:
        frappe.throw(_("warehouse is required"))

    moves = _enrich_moves_from_payload(payload, _parse_moves(payload), warehouse)
    if not moves:
        frappe.throw(_("moves (or items/lines) is required and must be a non-empty list"))

    voucher_doctype, voucher_name = _voucher_from_payload(payload)
    if not voucher_name:
        frappe.throw(_("voucher_name or stock_entry (in-transit / transfer-in ref) is required"))

    if not frappe.db.exists(voucher_doctype, voucher_name):
        frappe.throw(_("{0} {1} not found").format(voucher_doctype, voucher_name))

    remarks = cstr(payload.get("remarks") or _("WMS floor push for {0}").format(voucher_name))
    reallocate_empty = cint(payload.get("reallocate_from_empty_carton", 1))

    normalized = []
    for raw in moves:
        row = _normalize_move_row(raw)
        if not row["item_code"] or row["qty"] <= 0:
            continue
        if not row["location"]:
            frappe.throw(_("location / bin_location is required for item {0}").format(row["item_code"]))
        if not row["carton"]:
            frappe.throw(_("carton_id / carton is required for item {0}").format(row["item_code"]))
        row["warehouse"] = normalize_stock_balance_warehouse(row["warehouse"]) or warehouse
        normalized.append(row)

    if not normalized:
        frappe.throw(_("No valid move lines with item_code, qty, location, and carton"))

    validate_bin_locations_for_transfer(
        [
            {
                "item_code": r["item_code"],
                "qty": r["qty"],
                "source_location": r["location"],
                "source_carton": r["carton"],
            }
            for r in normalized
        ],
        warehouse,
    )

    applied = []
    skipped = []
    line_index = 0

    for row in normalized:
        item_code = row["item_code"]
        qty = row["qty"]
        loc = resolve_bin_location(row["location"], warehouse)
        carton = row["carton"]
        wh = row["warehouse"] or warehouse

        if _floor_in_already_applied(voucher_doctype, voucher_name, item_code, loc, carton):
            skipped.append({"item_code": item_code, "location": loc, "carton": carton, "reason": "already_applied"})
            continue

        if reallocate_empty:
            try:
                out = _take_from_empty_carton_row(
                    company=company,
                    warehouse=wh,
                    item_code=item_code,
                    location=loc,
                    qty=qty,
                    voucher_doctype=voucher_doctype,
                    voucher_name=voucher_name,
                    txn_suffix=str(line_index),
                    remarks=remarks,
                )
                if out:
                    applied.append({"phase": "out_empty", **out})
            except Exception as exc:
                frappe.throw(
                    _("Cannot reallocate item {0} from empty carton at {1}: {2}").format(item_code, loc, exc)
                )

        txn_id = f"{voucher_name}:FLOOR:IN:{item_code}:{loc}:{carton or ''}:{line_index}"
        line_index += 1
        applied.append(
            {
                "phase": "in_carton",
                **apply_line_movement(
                    company=company,
                    warehouse=wh,
                    item_code=item_code,
                    location=loc,
                    carton=carton,
                    qty_delta=qty,
                    event_type="Receive",
                    voucher_doctype=voucher_doctype,
                    voucher_name=voucher_name,
                    txn_id=txn_id,
                    remarks=remarks,
                ),
            }
        )

    return {
        "ok": True,
        "company": company,
        "warehouse": warehouse,
        "voucher_doctype": voucher_doctype,
        "voucher_name": voucher_name,
        "move_count": len(normalized),
        "applied_count": len(applied),
        "skipped": skipped,
        "applied": applied,
    }

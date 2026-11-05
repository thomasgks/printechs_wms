# -*- coding: utf-8 -*-
"""Shared WMS location stock movements for transfer out/in aligned with ERP Stock Entry."""

from __future__ import annotations

from collections import defaultdict

import frappe
from frappe import _
from frappe.utils import flt, now_datetime, cstr

BALANCE_DT = "WMS Stock Balance"
LEDGER_DT = "WMS Stock Ledger Entry"
BIN_LOCATION_DT = "WMS Bin Location"

LOCATION_KEYS = (
    "source_location",
    "from_location",
    "from_bin",
    "from_bin_location",
    "bin_location",
    "location",
)
CARTON_KEYS = (
    "source_carton",
    "from_carton",
    "carton",
    "carton_id",
)
TARGET_LOCATION_KEYS = (
    "target_location",
    "to_location",
    "to_bin",
    "to_bin_location",
    "destination_location",
    "bin_location",
    "location",
)
TARGET_CARTON_KEYS = (
    "target_carton",
    "to_carton",
    "carton",
    "carton_id",
)


def _pick_allowed_event_type(preferred: str) -> str:
    meta = frappe.get_meta(LEDGER_DT)
    if not meta.has_field("event_type"):
        return preferred
    df = meta.get_field("event_type")
    options = [o.strip() for o in (df.options or "").split("\n") if o.strip()]
    if preferred in options:
        return preferred
    for cand in ("Transfer", "Receive", "Putaway", "Adjust", "CycleCount"):
        if cand in options:
            return cand
    return options[0] if options else preferred


def resolve_bin_location(location_value: str | None, warehouse: str | None = None) -> str | None:
    s = cstr(location_value).strip()
    if not s:
        return None
    if frappe.db.exists(BIN_LOCATION_DT, s):
        return s
    name = frappe.db.get_value(BIN_LOCATION_DT, {"location_id": s}, "name")
    if name:
        return name
    if warehouse:
        name = frappe.db.get_value(
            BIN_LOCATION_DT,
            {"location_id": s, "erp_warehouse": warehouse},
            "name",
        )
        if name:
            return name
    return s


def _first_key(row: dict, keys: tuple[str, ...]) -> str:
    for key in keys:
        val = row.get(key)
        if val is not None and cstr(val).strip():
            return cstr(val).strip()
    return ""


def normalize_out_line(row: dict) -> dict:
    row = row or {}
    return {
        "item_code": cstr(row.get("item_code")).strip(),
        "qty": flt(row.get("qty")),
        "location": _first_key(row, LOCATION_KEYS),
        "carton": _first_key(row, CARTON_KEYS) or None,
    }


PICK_LINE_PAYLOAD_KEYS = ("pick_lines", "packed_lines", "wms_pick_lines", "floor_pick_lines")


def _qty_by_item_code(rows) -> dict[str, float]:
    totals: dict[str, float] = defaultdict(float)
    for raw in rows or []:
        if not isinstance(raw, dict):
            continue
        line = normalize_out_line(raw)
        if line["item_code"] and line["qty"] > 0:
            totals[line["item_code"]] += line["qty"]
    return dict(totals)


def payload_has_pick_lines(payload: dict | None) -> bool:
    payload = payload or {}
    for key in PICK_LINE_PAYLOAD_KEYS:
        raw = payload.get(key)
        if isinstance(raw, list) and raw:
            return True
        if isinstance(raw, str) and raw.strip():
            return True
    return False


def _parse_pick_line_list(payload: dict) -> list[dict]:
    for key in PICK_LINE_PAYLOAD_KEYS:
        raw = payload.get(key)
        if raw is None:
            continue
        if isinstance(raw, str):
            try:
                raw = frappe.parse_json(raw)
            except Exception:
                continue
        if isinstance(raw, list) and raw:
            return [r for r in raw if isinstance(r, dict)]
    return []


def validate_pick_lines_match_summary(pick_lines: list, summary_items: list, *, label: str = "items") -> None:
    """Ensure floor pick lines sum to the same qty per item as STE/summary rows."""
    pick_totals = _qty_by_item_code(pick_lines)
    summary_totals = _qty_by_item_code(summary_items)
    if not summary_totals:
        frappe.throw(_("{0} is required to validate pick lines").format(label))

    errors = []
    for item_code, ste_qty in summary_totals.items():
        pick_qty = flt(pick_totals.get(item_code))
        if abs(pick_qty - ste_qty) > 1e-6:
            errors.append(
                _("item {0}: pick_lines total {1} does not match {2} total {3}").format(
                    item_code, pick_qty, label, ste_qty
                )
            )
    for item_code in pick_totals:
        if item_code not in summary_totals:
            errors.append(_("item {0}: pick_lines has no matching {1} row").format(item_code, label))

    if errors:
        frappe.throw("<br>".join(errors), title=_("pick_lines qty mismatch"))


def resolve_transfer_out_items(payload: dict) -> tuple[list[dict], str]:
    """
    Rows for apply_transfer_out.

    Prefer explicit pick_lines (one row per floor pick). Fall back to payload items when
    each row already has location + carton (e.g. MR dispatch append).
    """
    payload = payload or {}
    pick_lines = _parse_pick_line_list(payload)
    summary = payload.get("items") or []

    if pick_lines:
        if summary:
            validate_pick_lines_match_summary(pick_lines, summary, label="items")
        return pick_lines, "pick_lines"

    items = summary if isinstance(summary, list) else []
    if not items:
        return [], "empty"

    by_item: dict[str, list[dict]] = defaultdict(list)
    for raw in items:
        if not isinstance(raw, dict):
            continue
        line = normalize_out_line(raw)
        if line["item_code"] and line["qty"] > 0:
            by_item[line["item_code"]].append(line)

    multi_carton = any(len(lines) > 1 for lines in by_item.values())
    if multi_carton:
        return items, "items_multi_carton"

    return items, "items"


def ste_summary_items_from_payload(payload: dict) -> list[dict]:
    """One row per item_code for Stock Entry (from items summary or aggregated pick_lines)."""
    payload = payload or {}
    raw_items = payload.get("items") or []
    if isinstance(raw_items, list) and raw_items:
        totals = _qty_by_item_code(raw_items)
        return [{"item_code": code, "qty": qty} for code, qty in sorted(totals.items()) if qty > 0]

    pick_lines = _parse_pick_line_list(payload)
    if pick_lines:
        totals = _qty_by_item_code(pick_lines)
        return [{"item_code": code, "qty": qty} for code, qty in sorted(totals.items()) if qty > 0]

    return []


def wms_transfer_carton_risk_hint(payload: dict, wms_items_source: str) -> str | None:
    """Advisory when legacy single-row-per-SKU may post all qty from one carton."""
    if wms_items_source in ("pick_lines", "items_multi_carton"):
        return None
    payload = payload or {}
    if not cstr(payload.get("material_request")).strip():
        return None
    by_item = _qty_by_item_code(payload.get("items") or [])
    if any(flt(q) > 1 for q in by_item.values()) and not payload_has_pick_lines(payload):
        return _(
            "Dispatch used summary items only (no pick_lines). "
            "Send pick_lines for correct carton-level WMS ledger."
        )
    return None


def validate_transfer_out_items(items, *, require_carton: bool = True) -> None:
    """Reject transfer-out payloads that would trigger warehouse auto-allocation."""
    if not items or not isinstance(items, list):
        frappe.throw(_("items is required and must be a list"))

    missing = []
    for raw in items:
        line = normalize_out_line(raw)
        if not line["item_code"] or line["qty"] <= 0:
            continue
        if not line["location"]:
            missing.append(_("item {0}: bin location is required").format(line["item_code"]))
        if require_carton and not line["carton"]:
            missing.append(_("item {0}: carton ID is required").format(line["item_code"]))

    if missing:
        frappe.throw(
            _("WMS transfer rejected — location and carton are required on every item line. "
              "Auto warehouse pick is disabled.<br>{0}").format("<br>".join(missing)),
            title=_("Missing Pick Location / Carton"),
        )


def validate_bin_locations_for_transfer(items, from_warehouse: str) -> None:
    """Ensure each line's bin resolves to an existing WMS Bin Location for the from warehouse."""
    if not items:
        return
    from printechs_wms.api.stock_balance_indexes import normalize_stock_balance_warehouse, warehouses_same

    from_warehouse = normalize_stock_balance_warehouse(from_warehouse) or from_warehouse
    bad = []
    for raw in items:
        line = normalize_out_line(raw)
        if not line["item_code"] or line["qty"] <= 0:
            continue
        loc_raw = line["location"]
        if not loc_raw:
            continue
        resolved = resolve_bin_location(loc_raw, from_warehouse)
        if not resolved or not frappe.db.exists(BIN_LOCATION_DT, resolved):
            bad.append(
                _("item {0}: bin location {1} is not a valid WMS Bin Location").format(
                    line["item_code"], loc_raw
                )
            )
            continue
        wh = frappe.db.get_value(BIN_LOCATION_DT, resolved, "erp_warehouse")
        if wh and from_warehouse and not warehouses_same(wh, from_warehouse):
            bad.append(
                _("item {0}: bin {1} belongs to warehouse {2}, not {3}").format(
                    line["item_code"], resolved, wh, from_warehouse
                )
            )
    if bad:
        frappe.throw("<br>".join(bad), title=_("Invalid Bin Location"))


def normalize_in_line(row: dict) -> dict:
    row = row or {}
    return {
        "item_code": cstr(row.get("item_code")).strip(),
        "qty": flt(row.get("qty")),
        "location": _first_key(row, TARGET_LOCATION_KEYS),
        "carton": _first_key(row, TARGET_CARTON_KEYS) or None,
    }


def get_wms_warehouse_total(company: str, warehouse: str, item_code: str) -> float:
    rows = frappe.get_all(
        BALANCE_DT,
        filters={"company": company, "warehouse": warehouse, "item_code": item_code},
        fields=["qty"],
    )
    return sum(flt(r.get("qty")) for r in rows)


def get_erp_bin_qty(item_code: str, warehouse: str) -> float:
    return flt(frappe.db.get_value("Bin", {"item_code": item_code, "warehouse": warehouse}, "actual_qty"))


def ledger_applied_for_voucher(voucher_doctype: str, voucher_name: str) -> bool:
    return bool(
        frappe.db.exists(
            LEDGER_DT,
            {"voucher_doctype": voucher_doctype, "voucher_name": voucher_name},
        )
    )


def _balance_filters(company, warehouse, item_code, location, carton):
    filters = {
        "company": company,
        "warehouse": warehouse,
        "item_code": item_code,
        "location": location,
    }
    if carton:
        filters["carton"] = carton
    else:
        filters["carton"] = ["in", ["", None]]
    return filters


def _get_balance_row(company, warehouse, item_code, location, carton):
    if carton:
        return frappe.db.get_value(
            BALANCE_DT,
            {"company": company, "warehouse": warehouse, "item_code": item_code, "location": location, "carton": carton},
            ["name", "qty"],
            as_dict=True,
        )
    rows = frappe.get_all(
        BALANCE_DT,
        filters={"company": company, "warehouse": warehouse, "item_code": item_code, "location": location, "carton": ["in", ["", None]]},
        fields=["name", "qty", "carton"],
        limit=1,
    )
    return rows[0] if rows else None


def update_wms_balance(company, warehouse, item_code, location, carton, qty_delta) -> float:
    now_dt = now_datetime()
    row = _get_balance_row(company, warehouse, item_code, location, carton)
    carton_val = carton or ""

    if row:
        bal = frappe.get_doc(BALANCE_DT, row.name)
        bal.qty = flt(bal.qty) + flt(qty_delta)
        if bal.qty < 0:
            frappe.throw(
                _("Insufficient WMS stock for {0} at {1}/{2}. Available {3}, need {4}").format(
                    item_code,
                    location,
                    carton_val or "-",
                    flt(row.qty),
                    abs(flt(qty_delta)),
                )
            )
        bal.last_txn_datetime = now_dt
        bal.save(ignore_permissions=True)
        return flt(bal.qty)

    if flt(qty_delta) < 0:
        frappe.throw(_("No WMS stock row for {0} at {1}").format(item_code, location))

    bal = frappe.new_doc(BALANCE_DT)
    bal.company = company
    bal.warehouse = warehouse
    bal.item_code = item_code
    bal.location = location
    bal.carton = carton_val
    bal.qty = flt(qty_delta)
    bal.reserved_qty = 0
    bal.last_txn_datetime = now_dt
    bal.insert(ignore_permissions=True)
    return flt(bal.qty)


def insert_wms_ledger(
    *,
    company,
    item_code,
    location,
    carton,
    qty_change,
    qty_after,
    event_type,
    voucher_doctype,
    voucher_name,
    wms_txn_id,
    remarks=None,
):
    if frappe.db.exists(LEDGER_DT, {"wms_txn_id": wms_txn_id}):
        return None

    led = frappe.new_doc(LEDGER_DT)
    led.posting_datetime = now_datetime()
    led.company = company
    led.item_code = item_code
    led.location = location
    led.carton = carton or ""
    led.qty_change = flt(qty_change)
    led.qty_after = flt(qty_after)
    led.event_type = _pick_allowed_event_type(event_type)
    led.voucher_doctype = voucher_doctype
    led.voucher_name = voucher_name
    led.wms_txn_id = wms_txn_id
    if remarks:
        led.remarks = remarks
    led.insert(ignore_permissions=True)
    return led.name


def apply_line_movement(
    *,
    company,
    warehouse,
    item_code,
    location,
    carton,
    qty_delta,
    event_type,
    voucher_doctype,
    voucher_name,
    txn_id,
    remarks=None,
    update_balance=True,
):
    location = resolve_bin_location(location, warehouse)
    if not location:
        frappe.throw(_("Bin location is required for WMS movement on item {0}").format(item_code))

    existing = _get_balance_row(company, warehouse, item_code, location, carton)
    before = flt(existing.get("qty")) if existing else 0.0
    if update_balance:
        after = update_wms_balance(company, warehouse, item_code, location, carton, qty_delta)
    else:
        after = before
    insert_wms_ledger(
        company=company,
        item_code=item_code,
        location=location,
        carton=carton,
        qty_change=qty_delta,
        qty_after=after,
        event_type=event_type,
        voucher_doctype=voucher_doctype,
        voucher_name=voucher_name,
        wms_txn_id=txn_id,
        remarks=remarks,
    )
    return {"location": location, "carton": carton or "", "qty_change": qty_delta, "qty_after": after, "qty_before": before}


def _balance_rows_for_item(company, warehouse, item_code):
    return frappe.get_all(
        BALANCE_DT,
        filters={"company": company, "warehouse": warehouse, "item_code": item_code, "qty": [">", 0]},
        fields=["name", "location", "carton", "qty"],
        order_by="last_txn_datetime asc, location asc, carton asc",
    )


def _transfer_out_qty_map(voucher_doctype: str, voucher_name: str) -> dict[tuple[str, str, str], float]:
    out: dict[tuple[str, str, str], float] = {}
    for row in frappe.db.sql(
        """
        SELECT item_code, location, IFNULL(carton, '') AS carton, ABS(qty_change) AS qty
        FROM `tabWMS Stock Ledger Entry`
        WHERE voucher_doctype = %s
          AND voucher_name = %s
          AND qty_change < 0
        """,
        (voucher_doctype, voucher_name),
        as_dict=True,
    ):
        key = (cstr(row.item_code), cstr(row.location), cstr(row.carton or ""))
        out[key] = out.get(key, 0.0) + flt(row.qty)
    return out


def attach_desktop_mr_ledger_to_voucher(
    material_request: str,
    voucher_doctype: str,
    voucher_name: str,
) -> int:
    """Link desktop offline-sync pick rows to the voucher without changing balances."""
    material_request = cstr(material_request).strip()
    if not material_request:
        return 0

    rows = frappe.db.sql(
        """
        SELECT name
        FROM `tabWMS Stock Ledger Entry`
        WHERE remarks = %s
          AND qty_change < 0
          AND (voucher_name IS NULL OR voucher_name = '' OR voucher_name = %s)
          AND IFNULL(wms_txn_id, '') LIKE 'DESKTOP-STX-%%'
        """,
        (material_request, material_request),
        as_dict=True,
    )
    for row in rows:
        frappe.db.set_value(
            LEDGER_DT,
            row.name,
            {"voucher_doctype": voucher_doctype, "voucher_name": voucher_name},
            update_modified=False,
        )
    return len(rows)


def _is_insufficient_wms_error(exc: Exception) -> bool:
    msg = cstr(exc)
    return "Insufficient WMS stock" in msg or "No WMS stock row" in msg


def _apply_out_line_with_historical(
    *,
    company,
    from_warehouse,
    line: dict,
    voucher_doctype,
    voucher_name,
    txn_id,
    remarks=None,
    allow_historical=False,
    qty=None,
):
    qty = flt(qty if qty is not None else line["qty"])
    if qty <= 1e-9:
        return None, None

    kwargs = dict(
        company=company,
        warehouse=from_warehouse,
        item_code=line["item_code"],
        location=line["location"],
        carton=line["carton"],
        qty_delta=-qty,
        event_type="Transfer",
        voucher_doctype=voucher_doctype,
        voucher_name=voucher_name,
        txn_id=txn_id,
        remarks=remarks,
    )
    try:
        return apply_line_movement(**kwargs, update_balance=True), "balance"
    except Exception as exc:
        if not allow_historical or not _is_insufficient_wms_error(exc):
            raise
        return apply_line_movement(**kwargs, update_balance=False), "ledger_only"


def allocate_and_apply_out(
    *,
    company,
    warehouse,
    item_code,
    qty,
    voucher_doctype,
    voucher_name,
    txn_prefix,
    remarks=None,
):
    remaining = flt(qty)
    if remaining <= 0:
        return []

    applied = []
    rows = _balance_rows_for_item(company, warehouse, item_code)
    available = sum(flt(r.qty) for r in rows)
    if available + 1e-9 < remaining:
        frappe.throw(
            _("Insufficient WMS stock for {0} in {1}. Available {2}, required {3}").format(
                item_code, warehouse, available, remaining
            )
        )

    for row in rows:
        if remaining <= 1e-9:
            break
        take = min(flt(row.qty), remaining)
        if take <= 1e-9:
            continue
        txn_id = f"{txn_prefix}:{item_code}:{row.location}:{row.carton or ''}:{len(applied)}"
        applied.append(
            apply_line_movement(
                company=company,
                warehouse=warehouse,
                item_code=item_code,
                location=row.location,
                carton=row.carton or None,
                qty_delta=-take,
                event_type="Transfer",
                voucher_doctype=voucher_doctype,
                voucher_name=voucher_name,
                txn_id=txn_id,
                remarks=remarks,
            )
        )
        remaining -= take

    return applied


def default_receive_location(warehouse: str) -> str | None:
    loc = frappe.db.get_value(
        BIN_LOCATION_DT,
        {"erp_warehouse": warehouse, "status": "Active"},
        "name",
        order_by="location_id asc",
    )
    return loc


def apply_transfer_out(
    *,
    company,
    from_warehouse,
    items,
    voucher_doctype,
    voucher_name,
    external_ref=None,
    remarks=None,
    strict_location=True,
    require_carton=True,
    material_request=None,
    allow_historical=False,
):
    material_request = cstr(material_request).strip()
    use_delta_mode = bool(material_request or allow_historical)

    if not use_delta_mode and ledger_applied_for_voucher(voucher_doctype, voucher_name):
        return {"ok": True, "skipped": True, "reason": "ledger_exists", "lines": []}

    if strict_location:
        validate_transfer_out_items(items, require_carton=require_carton)

    attached_desktop = 0
    if material_request:
        attached_desktop = attach_desktop_mr_ledger_to_voucher(
            material_request, voucher_doctype, voucher_name
        )

    existing_out = _transfer_out_qty_map(voucher_doctype, voucher_name) if use_delta_mode else {}

    txn_prefix = cstr(external_ref or voucher_name)
    applied = []
    ledger_only = []
    skipped_existing = []
    pooled: dict[str, float] = {}
    line_index = 0

    for raw in items or []:
        line = normalize_out_line(raw)
        if not line["item_code"] or line["qty"] <= 0:
            continue
        if line["location"]:
            if require_carton and not line["carton"]:
                frappe.throw(
                    _("Carton ID is required for item {0}. Auto warehouse pick is disabled.").format(
                        line["item_code"]
                    )
                )
            loc = resolve_bin_location(line["location"], from_warehouse)
            key = (line["item_code"], loc, cstr(line["carton"] or ""))
            target_qty = flt(line["qty"])
            remaining = target_qty
            if use_delta_mode:
                remaining = target_qty - flt(existing_out.get(key))
                if remaining <= 1e-9:
                    skipped_existing.append(
                        {"item_code": line["item_code"], "location": loc, "carton": line["carton"], "qty": target_qty}
                    )
                    continue

            txn_id = f"{txn_prefix}:{line['item_code']}:{loc}:{line['carton'] or ''}:OUT:{line_index}"
            line_index += 1
            result, mode = _apply_out_line_with_historical(
                company=company,
                from_warehouse=from_warehouse,
                line=line,
                voucher_doctype=voucher_doctype,
                voucher_name=voucher_name,
                txn_id=txn_id,
                remarks=remarks,
                allow_historical=allow_historical,
                qty=remaining,
            )
            if result:
                applied.append(result)
                if mode == "ledger_only":
                    ledger_only.append(result)
                if use_delta_mode:
                    existing_out[key] = flt(existing_out.get(key)) + remaining
        elif strict_location:
            frappe.throw(_("source_location is required for item {0}").format(line["item_code"]))
        else:
            pooled[line["item_code"]] = pooled.get(line["item_code"], 0) + line["qty"]

    if pooled and strict_location:
        frappe.throw(
            _("WMS transfer rejected — every item line must include bin location and carton. "
              "Auto warehouse pick is disabled."),
            title=_("Missing Pick Location / Carton"),
        )

    for item_code, qty in pooled.items():
        applied.extend(
            allocate_and_apply_out(
                company=company,
                warehouse=from_warehouse,
                item_code=item_code,
                qty=qty,
                voucher_doctype=voucher_doctype,
                voucher_name=voucher_name,
                txn_prefix=txn_prefix,
                remarks=remarks,
            )
        )

    if use_delta_mode and not applied and (skipped_existing or attached_desktop):
        return {
            "ok": True,
            "skipped": True,
            "reason": "desktop_picks_linked",
            "attached_desktop": attached_desktop,
            "skipped_existing": skipped_existing,
            "lines": [],
        }

    return {
        "ok": True,
        "skipped": False,
        "attached_desktop": attached_desktop,
        "ledger_only_count": len(ledger_only),
        "skipped_existing_count": len(skipped_existing),
        "lines": applied,
    }


def apply_transfer_in(
    *,
    company,
    to_warehouse,
    items,
    voucher_doctype,
    voucher_name,
    external_ref=None,
    remarks=None,
    strict_location=False,
):
    if ledger_applied_for_voucher(voucher_doctype, voucher_name):
        return {"ok": True, "skipped": True, "reason": "ledger_exists", "lines": []}

    txn_prefix = cstr(external_ref or voucher_name)
    applied = []

    for raw in items or []:
        line = normalize_in_line(raw)
        if not line["item_code"] or line["qty"] <= 0:
            continue

        location = line["location"]
        if not location:
            if strict_location:
                frappe.throw(_("target_location is required for item {0}").format(line["item_code"]))
            location = default_receive_location(to_warehouse)
            if not location:
                frappe.throw(
                    _("No receive bin location found for warehouse {0}. Send target_location in payload.").format(
                        to_warehouse
                    )
                )

        loc = resolve_bin_location(location, to_warehouse)
        txn_id = f"{txn_prefix}:{line['item_code']}:{loc}:{line['carton'] or ''}:IN"
        applied.append(
            apply_line_movement(
                company=company,
                warehouse=to_warehouse,
                item_code=line["item_code"],
                location=location,
                carton=line["carton"],
                qty_delta=line["qty"],
                event_type="Transfer",
                voucher_doctype=voucher_doctype,
                voucher_name=voucher_name,
                txn_id=txn_id,
                remarks=remarks,
            )
        )

    return {"ok": True, "skipped": False, "lines": applied}


def _stock_entry_source_items(se) -> tuple[str | None, str | None, list[dict]]:
    items = []
    from_wh = None
    to_wh = None
    for row in se.items or []:
        from_wh = from_wh or row.s_warehouse
        to_wh = to_wh or row.t_warehouse
        items.append({"item_code": row.item_code, "qty": flt(row.qty)})
    return from_wh, to_wh, items


def _stock_entry_wms_erp_gaps(company: str, from_wh: str, items: list[dict]) -> list[dict]:
    gaps = []
    for row in items:
        item_code = row["item_code"]
        wms_total = get_wms_warehouse_total(company, from_wh, item_code)
        erp_qty = get_erp_bin_qty(item_code, from_wh)
        gaps.append(
            {
                "item_code": item_code,
                "transfer_qty": flt(row["qty"]),
                "wms_total": wms_total,
                "erp_bin": erp_qty,
                "wms_excess": max(0.0, wms_total - erp_qty),
                "wms_short": max(0.0, erp_qty - wms_total),
            }
        )
    return gaps


def _erp_align_qty_already_applied(stock_entry_name: str, item_code: str) -> float:
    """Qty already removed from WMS floor via ERP_ALIGN rows for this Stock Entry line item."""
    return abs(
        flt(
            frappe.db.sql(
                """
                SELECT IFNULL(SUM(qty_change), 0)
                FROM `tabWMS Stock Ledger Entry`
                WHERE voucher_doctype = 'Stock Entry'
                  AND voucher_name = %s
                  AND item_code = %s
                  AND IFNULL(wms_txn_id, '') LIKE %s
                  AND qty_change < 0
                """,
                (stock_entry_name, item_code, f"{stock_entry_name}:ERP_ALIGN:%"),
            )[0][0]
        )
    )


def reconcile_stock_entry_transfer(stock_entry_name: str, *, dry_run: bool = False) -> dict:
    """Apply missing WMS transfer-out rows for an existing submitted Stock Entry."""
    se = frappe.get_doc("Stock Entry", stock_entry_name)
    if int(se.docstatus or 0) != 1:
        return {"ok": False, "error": "not_submitted", "stock_entry": stock_entry_name}

    from_wh, to_wh, items = _stock_entry_source_items(se)
    if not from_wh or not items:
        return {"ok": False, "error": "no_items", "stock_entry": stock_entry_name}

    ledger_exists = ledger_applied_for_voucher("Stock Entry", stock_entry_name)
    result = {
        "ok": True,
        "stock_entry": stock_entry_name,
        "from_warehouse": from_wh,
        "to_warehouse": to_wh,
        "item_count": len(items),
        "dry_run": dry_run,
        "ledger_exists": ledger_exists,
    }

    if dry_run:
        result["gaps"] = _stock_entry_wms_erp_gaps(se.company, from_wh, items)
        return result

    if ledger_exists:
        return {**result, "skipped": True, "reason": "ledger_exists"}

    return {
        "ok": False,
        "error": "missing_location_carton",
        "stock_entry": stock_entry_name,
        "message": _(
            "Cannot apply WMS transfer-out without bin location and carton on each item line. "
            "Auto warehouse pick is disabled."
        ),
    }


def align_wms_floor_to_erp_for_stock_entry(stock_entry_name: str, *, dry_run: bool = True) -> dict:
    """
    Reduce WMS floor on the Stock Entry source warehouse when it exceeds ERP Bin (post-transfer drift).

    Does not change ERP Bin. Idempotent per Stock Entry + item via wms_txn_id prefix ERP_ALIGN.
    """
    se = frappe.get_doc("Stock Entry", stock_entry_name)
    if int(se.docstatus or 0) != 1:
        return {"ok": False, "error": "not_submitted", "stock_entry": stock_entry_name}

    from_wh, to_wh, items = _stock_entry_source_items(se)
    if not from_wh or not items:
        return {"ok": False, "error": "no_items", "stock_entry": stock_entry_name}

    gaps = _stock_entry_wms_erp_gaps(se.company, from_wh, items)
    plan = []
    applied = []

    for gap in gaps:
        item_code = gap["item_code"]
        excess = flt(gap["wms_excess"])
        already = _erp_align_qty_already_applied(stock_entry_name, item_code)
        remaining = max(0.0, excess - already)
        entry = {**gap, "align_already_applied": already, "align_remaining": remaining}
        plan.append(entry)
        if remaining <= 1e-9:
            continue
        if dry_run:
            continue

        line_index = 0
        for row in _balance_rows_for_item(se.company, from_wh, item_code):
            if remaining <= 1e-9:
                break
            take = min(flt(row.qty), remaining)
            if take <= 1e-9:
                continue
            txn_id = f"{stock_entry_name}:ERP_ALIGN:{item_code}:{row.location}:{row.carton or ''}:{line_index}"
            line_index += 1
            applied.append(
                apply_line_movement(
                    company=se.company,
                    warehouse=from_wh,
                    item_code=item_code,
                    location=row.location,
                    carton=row.carton or None,
                    qty_delta=-take,
                    event_type=_pick_allowed_event_type("Adjust"),
                    voucher_doctype="Stock Entry",
                    voucher_name=stock_entry_name,
                    txn_id=txn_id,
                    remarks=_("Align WMS floor to ERP Bin after {0}").format(stock_entry_name),
                )
            )
            remaining -= take

        if remaining > 1e-9:
            frappe.throw(
                _("Cannot align {0}: {1} qty still exceeds ERP Bin after picks").format(item_code, remaining)
            )

    out = {
        "ok": True,
        "stock_entry": stock_entry_name,
        "from_warehouse": from_wh,
        "to_warehouse": to_wh,
        "dry_run": dry_run,
        "plan": plan,
    }
    if not dry_run:
        out["applied"] = applied
        out["applied_count"] = len(applied)
        out["gaps_after"] = _stock_entry_wms_erp_gaps(se.company, from_wh, items)
    return out


@frappe.whitelist(methods=["POST"])
def align_wms_floor_to_erp_for_stock_entry_api(stock_entry_name=None, dry_run=1):
    """HTTP/bench entry: align WMS floor to ERP Bin for a submitted transfer Stock Entry."""
    stock_entry_name = cstr(stock_entry_name).strip()
    if not stock_entry_name:
        frappe.throw(_("stock_entry_name is required"))
    dry_run = bool(int(dry_run or 0))
    return align_wms_floor_to_erp_for_stock_entry(stock_entry_name, dry_run=dry_run)


def _item_erp_align_qty_already_applied(item_code: str, warehouse: str) -> float:
    prefix = f"ITEM_ALIGN:{item_code}:{warehouse}:"
    return abs(
        flt(
            frappe.db.sql(
                """
                SELECT IFNULL(SUM(qty_change), 0)
                FROM `tabWMS Stock Ledger Entry`
                WHERE item_code = %s
                  AND IFNULL(wms_txn_id, '') LIKE %s
                  AND qty_change < 0
                """,
                (item_code, prefix + "%"),
            )[0][0]
        )
    )


def align_wms_floor_to_erp_for_item(
    company: str,
    warehouse: str,
    item_code: str,
    *,
    dry_run: bool = True,
) -> dict:
    """
    When WMS floor total exceeds ERP Bin, reduce bin/carton balances until totals match.

    Does not change ERP. Idempotent via wms_txn_id prefix ITEM_ALIGN:{item}:{warehouse}:...
    """
    company = cstr(company).strip()
    warehouse = cstr(warehouse).strip()
    item_code = cstr(item_code).strip()
    if not (company and warehouse and item_code):
        frappe.throw(_("company, warehouse, and item_code are required"))

    wms_total = get_wms_warehouse_total(company, warehouse, item_code)
    erp_qty = get_erp_bin_qty(item_code, warehouse)
    excess = max(0.0, wms_total - erp_qty)
    short = max(0.0, erp_qty - wms_total)
    already = _item_erp_align_qty_already_applied(item_code, warehouse)
    remaining = max(0.0, excess - already)

    plan = {
        "item_code": item_code,
        "warehouse": warehouse,
        "wms_total": wms_total,
        "erp_bin": erp_qty,
        "wms_excess": excess,
        "wms_short": short,
        "align_already_applied": already,
        "align_remaining": remaining,
    }

    if excess <= 1e-9 and short <= 1e-9:
        return {"ok": True, "dry_run": dry_run, "aligned": True, "plan": plan, "message": _("Already matches ERP Bin")}

    if short > 1e-9:
        return {
            "ok": False,
            "error": "wms_short",
            "dry_run": dry_run,
            "plan": plan,
            "message": _(
                "ERP Bin ({0}) is higher than WMS floor ({1}). Add floor stock via receipt, transfer in, or cycle count — not auto-reduced."
            ).format(erp_qty, wms_total),
        }

    if remaining <= 1e-9:
        return {"ok": True, "dry_run": dry_run, "aligned": True, "plan": plan, "message": _("Align moves already applied")}

    if dry_run:
        return {"ok": True, "dry_run": True, "plan": plan, "would_reduce_qty": remaining}

    applied = []
    line_index = 0
    voucher_name = f"ITEM-ALIGN-{item_code}"
    for row in _balance_rows_for_item(company, warehouse, item_code):
        if remaining <= 1e-9:
            break
        take = min(flt(row.qty), remaining)
        if take <= 1e-9:
            continue
        txn_id = f"ITEM_ALIGN:{item_code}:{warehouse}:{row.location}:{row.carton or ''}:{line_index}"
        line_index += 1
        applied.append(
            apply_line_movement(
                company=company,
                warehouse=warehouse,
                item_code=item_code,
                location=row.location,
                carton=row.carton or None,
                qty_delta=-take,
                event_type=_pick_allowed_event_type("Adjust"),
                voucher_doctype="Item",
                voucher_name=voucher_name,
                txn_id=txn_id,
                remarks=_("Align WMS floor to ERP Bin ({0} in {1})").format(item_code, warehouse),
            )
        )
        remaining -= take

    if remaining > 1e-9:
        frappe.throw(
            _("Cannot align {0}: {1} qty still on WMS floor after picks").format(item_code, remaining)
        )

    return {
        "ok": True,
        "dry_run": False,
        "plan": plan,
        "applied": applied,
        "applied_count": len(applied),
        "wms_total_after": get_wms_warehouse_total(company, warehouse, item_code),
        "erp_bin": get_erp_bin_qty(item_code, warehouse),
    }


def _warehouse_for_wms_ledger_row(company: str, item_code: str, location: str, carton: str | None) -> str | None:
    carton_val = cstr(carton or "").strip()
    filters = {"company": company, "item_code": item_code, "location": location}
    if carton_val:
        filters["carton"] = carton_val
    wh = frappe.db.get_value(BALANCE_DT, filters, "warehouse")
    if wh:
        return wh
    if frappe.db.exists(BIN_LOCATION_DT, location):
        return frappe.db.get_value(BIN_LOCATION_DT, location, "erp_warehouse")
    return None


def _voucher_wms_already_reversed(voucher_doctype: str, voucher_name: str) -> bool:
    if not frappe.db.exists("DocType", LEDGER_DT):
        return False
    return bool(
        frappe.db.sql(
            """
            SELECT 1
            FROM `tabWMS Stock Ledger Entry`
            WHERE voucher_doctype = %s
              AND voucher_name = %s
              AND IFNULL(wms_txn_id, '') LIKE %s
            LIMIT 1
            """,
            (voucher_doctype, voucher_name, f"{voucher_name}:CANCEL:%"),
        )
    )


def reverse_wms_movements_for_voucher(
    voucher_doctype: str,
    voucher_name: str,
    *,
    company: str | None = None,
    remarks: str | None = None,
) -> dict:
    """
    Undo net WMS floor effect of a voucher (Stock Entry cancel).

    Posts offsetting ledger lines + updates WMS Stock Balance. Idempotent per voucher.
    """
    voucher_doctype = cstr(voucher_doctype).strip()
    voucher_name = cstr(voucher_name).strip()
    if not voucher_doctype or not voucher_name:
        frappe.throw(_("voucher_doctype and voucher_name are required"))

    if not frappe.db.exists("DocType", LEDGER_DT):
        return {"ok": True, "skipped": True, "reason": "no_ledger_doctype", "lines": []}

    if _voucher_wms_already_reversed(voucher_doctype, voucher_name):
        return {"ok": True, "skipped": True, "reason": "already_reversed", "lines": []}

    ledger_rows = frappe.get_all(
        LEDGER_DT,
        filters={"voucher_doctype": voucher_doctype, "voucher_name": voucher_name},
        fields=["company", "item_code", "location", "carton", "qty_change", "wms_txn_id"],
        limit_page_length=50000,
    )
    if not ledger_rows:
        return {"ok": True, "skipped": True, "reason": "no_ledger_rows", "lines": []}

    net: dict[tuple, float] = {}
    companies: dict[tuple, str] = {}

    for row in ledger_rows:
        txn_id = cstr(row.get("wms_txn_id") or "")
        if ":CANCEL:" in txn_id:
            continue
        comp = cstr(row.get("company") or company or "").strip()
        item_code = cstr(row.get("item_code")).strip()
        location = cstr(row.get("location")).strip()
        carton = cstr(row.get("carton") or "").strip()
        if not comp or not item_code or not location:
            continue
        key = (comp, item_code, location, carton)
        net[key] = net.get(key, 0.0) + flt(row.get("qty_change"))
        companies[key] = comp

    base_remarks = remarks or _("Reversal for cancelled {0} {1}").format(voucher_doctype, voucher_name)
    applied = []
    line_index = 0

    for key, total_change in net.items():
        if abs(total_change) < 1e-9:
            continue
        comp, item_code, location, carton = key
        warehouse = _warehouse_for_wms_ledger_row(comp, item_code, location, carton or None)
        if not warehouse:
            frappe.throw(
                _("Cannot reverse WMS stock for {0} at {1}: warehouse not found").format(item_code, location)
            )

        reversal_delta = -total_change
        carton_arg = carton or None
        txn_id = f"{voucher_name}:CANCEL:{item_code}:{location}:{carton or ''}:{line_index}"
        line_index += 1

        applied.append(
            apply_line_movement(
                company=comp,
                warehouse=warehouse,
                item_code=item_code,
                location=location,
                carton=carton_arg,
                qty_delta=reversal_delta,
                event_type="Adjust",
                voucher_doctype=voucher_doctype,
                voucher_name=voucher_name,
                txn_id=txn_id,
                remarks=base_remarks,
                update_balance=True,
            )
        )

    if not applied:
        return {"ok": True, "skipped": True, "reason": "net_zero", "lines": []}

    return {"ok": True, "skipped": False, "lines": applied, "count": len(applied)}


@frappe.whitelist(methods=["POST"])
def reconcile_post_count_transfers(stock_entries=None, posting_date_from=None, dry_run=0):
    """Reconcile WMS transfer-out for desktop pushes after cycle count."""
    dry_run = int(dry_run or 0)

    names = []
    if stock_entries:
        if isinstance(stock_entries, str):
            stock_entries = frappe.parse_json(stock_entries)
        names = list(stock_entries or [])

    if not names:
        filters = {"docstatus": 1, "remarks": ["like", "%Push from WMS Desktop%"]}
        if posting_date_from:
            filters["posting_date"] = [">=", posting_date_from]
        names = frappe.get_all("Stock Entry", filters=filters, pluck="name", order_by="posting_date asc, name asc")

    results = []
    for name in names:
        results.append(reconcile_stock_entry_transfer(name, dry_run=bool(dry_run)))

    return {"ok": True, "count": len(results), "results": results}

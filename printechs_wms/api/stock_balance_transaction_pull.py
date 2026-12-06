# -*- coding: utf-8 -*-
"""
Transaction-scoped WMS stock pull for WMS API / Desktop (replace apply).

See doc/STOCK_TRANSACTION_PULL.md for the locked contract.
"""
from __future__ import annotations

import json
from typing import Any

import frappe
from frappe import _
from frappe.utils import cint, flt, getdate, cstr

from printechs_wms.api.stock_balance_indexes import normalize_stock_balance_warehouse
from printechs_wms.api.wms_stock_movement import resolve_bin_location

BALANCE_DT = "WMS Stock Balance"
LEDGER_DT = "WMS Stock Ledger Entry"
BIN_LOCATION_DT = "WMS Bin Location"

ALLOWED_DOCTYPES = ("Stock Entry", "Purchase Receipt", "Stock Reconciliation")
DOCSTATUS_LABEL = {0: "Draft", 1: "Submitted", 2: "Cancelled"}


def _safe_json_body() -> dict | None:
    try:
        data = getattr(frappe.request, "data", None)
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


def _merge_payload(**kwargs) -> dict:
    """JSON body overrides form_dict; supports nested keys from desktop."""
    out = dict(frappe.form_dict or {})
    for k, v in kwargs.items():
        if v is not None:
            out[k] = v
    body = _safe_json_body()
    if isinstance(body, dict):
        out.update(body)
    return out


def _parse_string_list(value) -> list[str]:
    if value is None:
        return []
    if isinstance(value, str):
        value = value.strip()
        if not value:
            return []
        try:
            parsed = json.loads(value)
            if isinstance(parsed, list):
                return [cstr(x).strip() for x in parsed if cstr(x).strip()]
        except Exception:
            pass
        return [x.strip() for x in value.split(",") if x.strip()]
    if isinstance(value, (list, tuple)):
        return [cstr(x).strip() for x in value if cstr(x).strip()]
    return []


def _status_label(docstatus: int) -> str:
    return DOCSTATUS_LABEL.get(cint(docstatus), "Unknown")


def _normalize_carton(carton) -> str:
    return cstr(carton).strip()


def _normalize_location(location) -> str:
    return cstr(location).strip()


def _balance_row_to_api(row: dict, *, source_doctype: str | None = None, source_name: str | None = None) -> dict:
    out = {
        "item_code": cstr(row.get("item_code")).strip(),
        "warehouse": cstr(row.get("warehouse")).strip(),
        "location": _normalize_location(row.get("location")),
        "carton": _normalize_carton(row.get("carton")),
        "qty": flt(row.get("qty")),
        "reserved_qty": flt(row.get("reserved_qty")),
        "last_txn_datetime": row.get("last_txn_datetime"),
    }
    if source_doctype:
        out["source_doctype"] = source_doctype
    if source_name:
        out["source_name"] = source_name
    return out


def _cleared_carton_row(item_code, location, carton, previous_qty) -> dict:
    return {
        "item_code": cstr(item_code).strip(),
        "location": _normalize_location(location),
        "carton": _normalize_carton(carton),
        "previous_qty": flt(previous_qty),
        "qty_after": 0,
    }


def _load_voucher_doc(doctype: str, name: str):
    if doctype not in ALLOWED_DOCTYPES:
        frappe.throw(_("doctype must be one of: {0}").format(", ".join(ALLOWED_DOCTYPES)))
    if not name:
        frappe.throw(_("name is required"))
    if not frappe.db.exists(doctype, name):
        frappe.throw(_("{0} {1} not found").format(doctype, name))
    return frappe.get_doc(doctype, name)


def _ledger_keys_for_voucher(voucher_doctype: str, voucher_name: str) -> list[dict]:
    if not frappe.db.exists("DocType", LEDGER_DT):
        return []
    return frappe.db.sql(
        """
        SELECT
            item_code,
            location,
            IFNULL(carton, '') AS carton,
            MAX(posting_datetime) AS last_ledger_dt
        FROM `tabWMS Stock Ledger Entry`
        WHERE voucher_doctype = %s
          AND voucher_name = %s
          AND IFNULL(item_code, '') != ''
        GROUP BY item_code, location, IFNULL(carton, '')
        """,
        (voucher_doctype, voucher_name),
        as_dict=True,
    )


def _cleared_cartons_from_ledger(voucher_doctype: str, voucher_name: str) -> list[dict]:
    if not frappe.db.exists("DocType", LEDGER_DT):
        return []
    rows = frappe.get_all(
        LEDGER_DT,
        filters={
            "voucher_doctype": voucher_doctype,
            "voucher_name": voucher_name,
            "qty_after": 0,
        },
        fields=["item_code", "location", "carton", "qty_change"],
        limit_page_length=50000,
    )
    out = []
    seen: set[tuple] = set()
    for row in rows:
        key = (
            cstr(row.get("item_code")).strip(),
            _normalize_location(row.get("location")),
            _normalize_carton(row.get("carton")),
        )
        if key in seen:
            continue
        seen.add(key)
        prev = abs(flt(row.get("qty_change")))
        out.append(_cleared_carton_row(key[0], key[1], key[2], prev))
    return out


def _line_location(row: dict) -> str:
    for key in (
        "source_location",
        "from_location",
        "from_bin",
        "target_location",
        "to_location",
        "to_bin",
        "bin_location",
        "location",
        "custom_bin_location",
        "custom_source_location",
        "custom_target_location",
    ):
        val = row.get(key)
        if val is not None and cstr(val).strip():
            return cstr(val).strip()
    return ""


def _line_carton(row: dict) -> str:
    for key in (
        "source_carton",
        "from_carton",
        "target_carton",
        "to_carton",
        "carton",
        "carton_id",
        "custom_carton",
        "custom_carton_id",
    ):
        val = row.get(key)
        if val is not None and cstr(val).strip():
            return cstr(val).strip()
    return ""


def _touch_specs_from_doc(doc) -> list[dict]:
    """Warehouse hints from voucher lines (union with ledger keys)."""
    specs: list[dict] = []
    doctype = doc.doctype

    if doctype == "Stock Entry":
        for row in doc.items or []:
            item_code = cstr(row.item_code).strip()
            if not item_code:
                continue
            loc = _line_location(row.as_dict() if hasattr(row, "as_dict") else row)
            carton = _line_carton(row.as_dict() if hasattr(row, "as_dict") else row)
            if row.get("s_warehouse"):
                specs.append(
                    {
                        "item_code": item_code,
                        "warehouse": normalize_stock_balance_warehouse(row.s_warehouse),
                        "location": resolve_bin_location(loc, row.s_warehouse) if loc else loc,
                        "carton": carton,
                    }
                )
            if row.get("t_warehouse"):
                specs.append(
                    {
                        "item_code": item_code,
                        "warehouse": normalize_stock_balance_warehouse(row.t_warehouse),
                        "location": resolve_bin_location(loc, row.t_warehouse) if loc else loc,
                        "carton": carton,
                    }
                )

    elif doctype == "Purchase Receipt":
        wh = normalize_stock_balance_warehouse(doc.get("set_warehouse") or doc.get("warehouse"))
        for row in doc.items or []:
            item_code = cstr(row.item_code).strip()
            if not item_code:
                continue
            line_wh = normalize_stock_balance_warehouse(row.get("warehouse") or wh)
            loc = _line_location(row.as_dict() if hasattr(row, "as_dict") else row)
            carton = _line_carton(row.as_dict() if hasattr(row, "as_dict") else row)
            specs.append(
                {
                    "item_code": item_code,
                    "warehouse": line_wh,
                    "location": resolve_bin_location(loc, line_wh) if loc else loc,
                    "carton": carton,
                }
            )

    elif doctype == "Stock Reconciliation":
        for row in doc.items or []:
            item_code = cstr(row.item_code).strip()
            if not item_code:
                continue
            line_wh = normalize_stock_balance_warehouse(row.get("warehouse"))
            loc = _line_location(row.as_dict() if hasattr(row, "as_dict") else row)
            carton = _line_carton(row.as_dict() if hasattr(row, "as_dict") else row)
            specs.append(
                {
                    "item_code": item_code,
                    "warehouse": line_wh,
                    "location": resolve_bin_location(loc, line_wh) if loc else loc,
                    "carton": carton,
                }
            )

    return specs


def _warehouse_from_bin(location: str) -> str | None:
    loc = _normalize_location(location)
    if not loc:
        return None
    if frappe.db.exists(BIN_LOCATION_DT, loc):
        wh = frappe.db.get_value(BIN_LOCATION_DT, loc, "erp_warehouse")
        return normalize_stock_balance_warehouse(wh)
    name = frappe.db.get_value(BIN_LOCATION_DT, {"location_id": loc}, "erp_warehouse")
    return normalize_stock_balance_warehouse(name)


def _fetch_balance_rows(company: str, item_code: str, location: str, carton: str) -> list[dict]:
    loc = _normalize_location(location)
    cart = _normalize_carton(carton)

    if loc:
        loc_clause = "location = %s"
        loc_params: tuple = (loc,)
    else:
        loc_clause = "(location IS NULL OR location = '')"
        loc_params = ()

    if cart:
        cart_clause = "carton = %s"
        cart_params: tuple = (cart,)
    else:
        cart_clause = "(carton IS NULL OR carton = '')"
        cart_params = ()

    return frappe.db.sql(
        f"""
        SELECT
            item_code,
            warehouse,
            location,
            IFNULL(carton, '') AS carton,
            qty,
            reserved_qty,
            last_txn_datetime
        FROM `tab{BALANCE_DT}`
        WHERE company = %s
          AND item_code = %s
          AND {loc_clause}
          AND {cart_clause}
        """,
        (company, item_code, *loc_params, *cart_params),
        as_dict=True,
    )


def _zero_balance_api_row(
    company: str,
    item_code: str,
    warehouse: str | None,
    location: str,
    carton: str,
    last_txn_datetime=None,
) -> dict:
    wh = normalize_stock_balance_warehouse(warehouse) or _warehouse_from_bin(location) or ""
    return {
        "item_code": item_code,
        "warehouse": wh,
        "location": _normalize_location(location),
        "carton": _normalize_carton(carton),
        "qty": 0.0,
        "reserved_qty": 0.0,
        "last_txn_datetime": last_txn_datetime,
    }


def _collect_touched_balance_rows(
    company: str,
    voucher_doctype: str,
    voucher_name: str,
    doc,
    *,
    source_doctype: str | None = None,
    source_name: str | None = None,
) -> list[dict]:
    source_doctype = source_doctype or voucher_doctype
    source_name = source_name or voucher_name

    key_meta: dict[tuple, dict] = {}

    for row in _ledger_keys_for_voucher(voucher_doctype, voucher_name):
        item_code = cstr(row.get("item_code")).strip()
        location = _normalize_location(row.get("location"))
        carton = _normalize_carton(row.get("carton"))
        key = (item_code, location, carton)
        key_meta[key] = {
            "last_ledger_dt": row.get("last_ledger_dt"),
            "warehouse_hint": key_meta.get(key, {}).get("warehouse_hint"),
        }

    for spec in _touch_specs_from_doc(doc):
        item_code = cstr(spec.get("item_code")).strip()
        location = _normalize_location(spec.get("location"))
        carton = _normalize_carton(spec.get("carton"))
        key = (item_code, location, carton)
        meta = key_meta.setdefault(key, {})
        if spec.get("warehouse"):
            meta["warehouse_hint"] = spec.get("warehouse")
        if not meta.get("last_ledger_dt"):
            meta["last_ledger_dt"] = None

    balances: list[dict] = []
    seen_wh_keys: set[tuple] = set()

    for (item_code, location, carton), meta in key_meta.items():
        rows = _fetch_balance_rows(company, item_code, location, carton)
        if rows:
            for bal in rows:
                wh_key = (
                    item_code,
                    cstr(bal.get("warehouse")).strip(),
                    location,
                    carton,
                )
                seen_wh_keys.add(wh_key)
                balances.append(
                    _balance_row_to_api(bal, source_doctype=source_doctype, source_name=source_name)
                )
        else:
            wh = meta.get("warehouse_hint")
            balances.append(
                _balance_row_to_api(
                    _zero_balance_api_row(
                        company,
                        item_code,
                        wh,
                        location,
                        carton,
                        last_txn_datetime=meta.get("last_ledger_dt"),
                    ),
                    source_doctype=source_doctype,
                    source_name=source_name,
                )
            )

    return balances


def pull_stock_for_transaction_payload(payload: dict | None = None) -> dict[str, Any]:
    data = _merge_payload()
    if isinstance(payload, dict):
        data.update(payload)

    company = cstr(data.get("company")).strip()
    doctype = cstr(data.get("doctype")).strip()
    name = cstr(data.get("name")).strip()
    replace = cint(data.get("replace") if data.get("replace") is not None else 1)

    if not company:
        frappe.throw(_("company is required"))

    doc = _load_voucher_doc(doctype, name)
    doc_company = cstr(doc.get("company")).strip()
    if doc_company and doc_company != company:
        frappe.throw(_("Document company {0} does not match request company {1}").format(doc_company, company))

    docstatus = cint(doc.docstatus)
    balances = _collect_touched_balance_rows(company, doctype, name, doc)
    cleared_cartons = _cleared_cartons_from_ledger(doctype, name)

    return {
        "ok": 1,
        "doctype": doctype,
        "name": name,
        "docstatus": docstatus,
        "status": _status_label(docstatus),
        "company": company,
        "replace": replace,
        "balances": [_strip_source_fields(b) for b in balances],
        "cleared_cartons": cleared_cartons,
    }


def _strip_source_fields(row: dict) -> dict:
    return {k: v for k, v in row.items() if not k.startswith("source_")}


def _document_summary(doctype: str, name: str) -> dict:
    fields = ["docstatus", "posting_date", "modified"]
    if doctype == "Stock Entry":
        fields.append("company")
    row = frappe.db.get_value(doctype, name, fields, as_dict=True) or {}
    docstatus = cint(row.get("docstatus"))
    return {
        "doctype": doctype,
        "name": name,
        "docstatus": docstatus,
        "status": _status_label(docstatus),
        "posting_date": str(row.get("posting_date") or ""),
        "modified": str(row.get("modified") or ""),
    }


def _doc_matches_date_window(row: dict, from_date, to_date) -> bool:
    fd = getdate(from_date)
    td = getdate(to_date)
    posting = row.get("posting_date")
    if posting and fd <= getdate(posting) <= td:
        return True
    modified = row.get("modified")
    if modified and fd <= getdate(modified) <= td:
        return True
    return False


def _discover_documents(
    company: str,
    from_date,
    to_date,
    doctypes: list[str],
    known_names: list[str],
    include_cancelled: int,
    include_submitted: int,
) -> list[dict]:
    statuses = []
    if cint(include_submitted):
        statuses.append(1)
    if cint(include_cancelled):
        statuses.append(2)

    by_key: dict[tuple[str, str], dict] = {}

    for dt in doctypes:
        if dt not in ALLOWED_DOCTYPES:
            continue

        if known_names:
            names_existing = [n for n in known_names if frappe.db.exists(dt, n)]
            if names_existing:
                for row in frappe.get_all(
                    dt,
                    filters={"name": ["in", names_existing], "company": company},
                    fields=["name", "docstatus", "posting_date", "modified"],
                    limit_page_length=len(names_existing) + 1,
                ):
                    by_key[(dt, row.name)] = row

        if not statuses:
            continue

        or_filters = [
            ["posting_date", "between", [from_date, to_date]],
            ["modified", "between", [f"{from_date} 00:00:00", f"{to_date} 23:59:59.999999"]],
        ]
        for row in frappe.get_all(
            dt,
            filters={"company": company, "docstatus": ["in", statuses]},
            or_filters=or_filters,
            fields=["name", "docstatus", "posting_date", "modified"],
            limit_page_length=500000,
        ):
            if (dt, row.name) in by_key:
                continue
            if _doc_matches_date_window(row, from_date, to_date):
                by_key[(dt, row.name)] = row

    docs = []
    for (dt, name), _row in sorted(by_key.items(), key=lambda x: str(x[1].get("modified") or "")):
        docs.append(_document_summary(dt, name))
    return docs


def pull_stock_transactions_for_wms_payload(payload: dict | None = None) -> dict[str, Any]:
    data = _merge_payload()
    if isinstance(payload, dict):
        data.update(payload)

    company = cstr(data.get("company")).strip()
    from_date = data.get("from_date")
    to_date = data.get("to_date")
    replace = cint(data.get("replace") if data.get("replace") is not None else 1)
    include_cancelled = cint(data.get("include_cancelled") if data.get("include_cancelled") is not None else 1)
    include_submitted = cint(data.get("include_submitted") if data.get("include_submitted") is not None else 1)
    page_size = cint(data.get("page_size") or 200)
    start = cint(data.get("start") or 0)

    doctypes = _parse_string_list(data.get("doctypes")) or list(ALLOWED_DOCTYPES)
    known_names = _parse_string_list(data.get("known_names"))

    if not company:
        frappe.throw(_("company is required"))
    if not from_date or not to_date:
        frappe.throw(_("from_date and to_date are required"))

    all_docs = _discover_documents(
        company,
        from_date,
        to_date,
        doctypes,
        known_names,
        include_cancelled,
        include_submitted,
    )

    page_docs = all_docs[start : start + page_size]
    has_more = len(all_docs) > start + page_size
    next_start = start + len(page_docs) if has_more else 0

    balances: list[dict] = []
    cleared_cartons: list[dict] = []

    for summary in page_docs:
        dt = summary["doctype"]
        name = summary["name"]
        doc = frappe.get_doc(dt, name)
        balances.extend(
            _collect_touched_balance_rows(company, dt, name, doc, source_doctype=dt, source_name=name)
        )
        cleared_cartons.extend(_cleared_cartons_from_ledger(dt, name))

    return {
        "ok": 1,
        "company": company,
        "from_date": str(from_date),
        "to_date": str(to_date),
        "replace": replace,
        "has_more": 1 if has_more else 0,
        "next_start": next_start,
        "documents": page_docs,
        "balances": balances,
        "cleared_cartons": cleared_cartons,
    }

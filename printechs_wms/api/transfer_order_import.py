# -*- coding: utf-8 -*-
"""
Import WMS Transfer Order from Excel (Header + Detail like ASN),
BUT Item sheet uses STORE allocation columns (from column D until first blank header).

Sheets:
  1) "WMS Transfer Order"        -> header rows
  2) "WMS Transfer Order Item"   -> item rows:
        A=parent, B=item_code, C=remarks, D..=STORE columns (header = store code/name)
        Read store columns starting from D until first blank header.
        For each row -> creates one item line per store column where qty > 0.

Parent linking:
  - item.parent can match header.name OR header.to_title
  - recommended to use header.to_title in Excel (human friendly)

Warehouse resolving:
  - Your Warehouse has custom field 'code' (not warehouse_code)
  - Resolver checks: exact name -> code -> warehouse_name -> fallback any non-group

Args:
  file_url: /files/xxx.xlsx
  sheet_name: optional header sheet name (default "WMS Transfer Order")
  create_new: 1 (default) create new (or update safely if existing), 0 update existing by name/to_title
  submit: 0/1

Returns:
  {
    ok, total_items, created, updated, errors, first_to, per_to, sheets_used
  }
"""

from __future__ import annotations

import io
import frappe
from frappe.utils import cstr, flt, getdate, nowdate
from frappe import _
from openpyxl import load_workbook


# ----------------------------
# Sheet names
# ----------------------------
SHEET_HEADER_DEFAULT = "WMS Transfer Order"
SHEET_ITEM_DEFAULT = "WMS Transfer Order Item"
ASN_DOCTYPE = "WMS ASN"

# Item sheet: store columns start at Column D (0-based index 3)
ITEM_STORE_START_COL = 3


# ----------------------------
# Column maps (scrubbed)
# ----------------------------
TO_HEADER_MAP = {
    "name": "name",
    "to_title": "to_title",
    "to title": "to_title",

    "asn": "asn",
    "asn_no": "asn",
    "asn no": "asn",
    "shipment_number": "asn",
    "shipment number": "asn",
    "shipment_no": "asn",

    "from_warehouse_code": "from_warehouse_code",
    "from warehouse code": "from_warehouse_code",

    "from_warehouse": "from_warehouse",
    "from warehouse": "from_warehouse",

    "prepared_by": "prepared_by",
    "prepared by": "prepared_by",

    "required_date": "required_date",
    "required date": "required_date",
    "required_date_(yyyy_mm_dd)": "required_date",

    "status": "status",
    "remarks": "remarks",
}


def _scrub(s):
    if s is None:
        return ""
    return cstr(s).strip().lower().replace(" ", "_").replace("-", "_")


def _cell_value(cell):
    v = cell.value
    if v is None:
        return None
    # If datetime/date, normalize
    try:
        if hasattr(v, "year") and hasattr(v, "month") and hasattr(v, "day"):
            return getdate(v)
    except Exception:
        pass
    return v


def _excel_to_rows(file_url=None, fcontent=None, filepath=None, sheet_name=None):
    """Load workbook and return list-of-rows for given sheet."""
    if file_url:
        f = frappe.get_doc("File", {"file_url": file_url})
        path_or_bytes = f.get_full_path()
    elif fcontent:
        path_or_bytes = io.BytesIO(fcontent)
    elif filepath:
        path_or_bytes = filepath
    else:
        return []

    wb = load_workbook(filename=path_or_bytes, data_only=True, read_only=True)
    try:
        if sheet_name and sheet_name in wb.sheetnames:
            ws = wb[sheet_name]
        else:
            ws = wb.active
        rows = [[_cell_value(c) for c in row] for row in ws.iter_rows()]
        return rows
    finally:
        wb.close()


def _map_row(row, headers, field_map):
    out = {}
    for idx, col in enumerate(headers):
        if idx >= len(row):
            break
        key = _scrub(col)
        if not key:
            continue
        field = field_map.get(key) or key
        val = row[idx]
        if val is not None and (val != "" or isinstance(val, (int, float))):
            out[field] = val
    return out


def _resolve_wms_asn_name(ref: str) -> str | None:
    """Link field value: WMS ASN name, or lookup by shipment_number / airway bill."""
    ref = cstr(ref).strip()
    if not ref:
        return None
    if frappe.db.exists(ASN_DOCTYPE, ref):
        return ref
    by_ship = frappe.get_all(
        ASN_DOCTYPE,
        filters={"shipment_number": ref, "docstatus": ["<", 2]},
        pluck="name",
        limit=2,
    )
    if len(by_ship) > 1:
        frappe.throw(
            _("Multiple WMS ASN records use Shipment Number {0}. Fix duplicates before creating a Transfer Order.").format(
                ref
            )
        )
    if by_ship:
        return by_ship[0]
    for field in ("airway_bill", "wms_ref"):
        if frappe.db.has_column(ASN_DOCTYPE, field):
            found = frappe.db.get_value(ASN_DOCTYPE, {field: ref}, "name")
            if found:
                return found
    return None


def _to_title_from_asn(asn_name: str) -> str:
    """Prefer human shipment_number (e.g. ASN-01112026); else ERP ASN name."""
    ship = frappe.db.get_value(ASN_DOCTYPE, asn_name, "shipment_number")
    if ship and cstr(ship).strip():
        return cstr(ship).strip()
    return cstr(asn_name).strip()


def _next_to_title_mmddyy(required_date=None) -> str:
    """Fallback when no shipment link: MMDDYY-NNNN (e.g. 110126-0001)."""
    d = getdate(required_date or nowdate())
    prefix = d.strftime("%m%d%y")
    like = f"{prefix}-%"
    rows = frappe.get_all(
        "WMS Transfer Order",
        filters={"to_title": ["like", like]},
        fields=["to_title"],
        limit_page_length=500,
    )
    max_seq = 0
    for row in rows:
        title = cstr(row.get("to_title") or "")
        if not title.startswith(prefix + "-"):
            continue
        tail = title[len(prefix) + 1 :]
        if tail.isdigit():
            max_seq = max(max_seq, int(tail))
    return f"{prefix}-{max_seq + 1:04d}"


def _validate_transfer_order_import_uniqueness(header_docs: list[dict]) -> list[str]:
    """Reject duplicate TO Number / WMS ASN within one Excel file (DB duplicates update via _find_existing_to)."""
    errors: list[str] = []
    seen_to: dict[str, int] = {}
    seen_asn: dict[str, int] = {}

    for idx, h in enumerate(header_docs, start=2):
        to_number = cstr(h.get("to_title") or "").strip()
        asn_name = cstr(h.get("asn") or "").strip()

        if to_number:
            if to_number in seen_to:
                errors.append(
                    _("Duplicate TO Number '{0}' in import file (rows {1} and {2}).").format(
                        to_number, seen_to[to_number], idx
                    )
                )
            else:
                seen_to[to_number] = idx

        if asn_name:
            if asn_name in seen_asn:
                errors.append(
                    _("Duplicate Shipment (WMS ASN) '{0}' in import file (rows {1} and {2}).").format(
                        asn_name, seen_asn[asn_name], idx
                    )
                )
            else:
                seen_asn[asn_name] = idx

    return errors


def _enrich_to_header(h: dict) -> list[str]:
    """Resolve asn link + default to_title to match shipment (or MMDDYY-NNNN)."""
    errors: list[str] = []
    raw_asn = cstr(h.get("asn") or "").strip()
    if raw_asn:
        resolved = _resolve_wms_asn_name(raw_asn)
        if not resolved:
            errors.append(
                _("Shipment not found for '{0}' (use WMS ASN name or shipment_number).").format(raw_asn)
            )
        else:
            h["asn"] = resolved

    if h.get("asn"):
        h["to_title"] = _to_title_from_asn(h["asn"])
    elif not cstr(h.get("to_title") or "").strip():
        h["to_title"] = _next_to_title_mmddyy(h.get("required_date"))

    return errors


def _build_header_lookup(header_docs: list[dict]) -> dict[str, dict]:
    """Map item parent keys (name, to_title, asn, shipment_number) -> header row."""
    lookup: dict[str, dict] = {}
    for h in header_docs:
        keys: set[str] = set()
        for k in (h.get("name"), h.get("to_title"), h.get("asn")):
            s = cstr(k or "").strip()
            if s:
                keys.add(s)
        if h.get("asn"):
            ship = frappe.db.get_value(ASN_DOCTYPE, h["asn"], "shipment_number")
            if ship and cstr(ship).strip():
                keys.add(cstr(ship).strip())
        for k in keys:
            lookup[k] = h
    return lookup


def _resolve_from_warehouse(from_warehouse_code: str, from_warehouse: str) -> tuple[str, str]:
    """Resolve active Warehouse. Returns (resolved_code, resolved_warehouse_docname)."""
    from printechs_wms.api.warehouse import merge_active_warehouse_filters, resolve_warehouse_docname

    code = cstr(from_warehouse_code or "").strip()
    name = cstr(from_warehouse or "").strip()

    wh = resolve_warehouse_docname(name=name, code=code, warehouse_name=name)
    if wh:
        wh_code = frappe.db.get_value("Warehouse", wh, "code") or code or wh
        return wh_code, wh

    any_wh = frappe.db.get_value("Warehouse", merge_active_warehouse_filters(), "name")
    if any_wh:
        any_code = frappe.db.get_value("Warehouse", any_wh, "code") or code or any_wh
        return any_code, any_wh

    frappe.throw("No active Warehouse found in system.")


def _find_existing_to(header: dict) -> str | None:
    """
    Find existing WMS Transfer Order (policy: one TO per ASN):
      1) header.asn (link)
      2) header.name
      3) header.to_title
    """
    from printechs_wms.api.transfer_order_validation import (
        find_active_transfer_order_by_to_number,
        find_active_transfer_order_for_asn,
        find_active_transfer_order_for_wms_asn,
    )

    to_number = cstr(header.get("to_title") or "").strip()
    if to_number:
        found = find_active_transfer_order_by_to_number(to_number)
        if found:
            return found

    raw_asn = cstr(header.get("asn") or "").strip()
    if raw_asn:
        found = find_active_transfer_order_for_asn(raw_asn)
        if found:
            return found
        resolved = _resolve_wms_asn_name(raw_asn)
        if resolved:
            found = find_active_transfer_order_for_wms_asn(resolved)
            if found:
                return found

    name = cstr(header.get("name") or "").strip()
    if name and frappe.db.exists("WMS Transfer Order", name):
        return name

    to_title = cstr(header.get("to_title") or "").strip()
    if to_title:
        found = frappe.db.get_value(
            "WMS Transfer Order",
            {"to_title": to_title, "docstatus": ["<", 2]},
            "name",
            order_by="modified desc",
        )
        if found:
            return found

    return None


def _get_store_columns_from_item_sheet(headers):
    """
    Item sheet format:
      A=parent, B=item_code, C=remarks, D.. = store columns until first blank header
    Returns: list of (col_index, store_name)
    """
    cols = []
    for idx in range(ITEM_STORE_START_COL, len(headers)):
        h = headers[idx]
        store = cstr(h).strip() if h is not None else ""
        if not store:
            break
        cols.append((idx, store))
    return cols


def _build_items_from_store_columns(i_headers, i_data):
    """
    Creates normalized item rows from store allocation columns.
    Output rows format:
      {parent, item_code, store, allocated_qty, remarks, sorted_qty, packed_qty}
    """
    store_cols = _get_store_columns_from_item_sheet(i_headers)
    out = []

    if not store_cols:
        return out

    for row in i_data:
        parent = cstr(row[0] if len(row) > 0 else "").strip()
        item_code = cstr(row[1] if len(row) > 1 else "").strip()
        remarks = cstr(row[2] if len(row) > 2 else "").strip() or None

        if not parent or not item_code:
            continue

        for col_idx, store_name in store_cols:
            if col_idx >= len(row):
                continue
            qty = flt(row[col_idx])
            if qty and qty > 0:
                out.append({
                    "parent": parent,
                    "item_code": item_code,
                    "store": store_name,
                    "allocated_qty": qty,
                    "remarks": remarks,
                    "sorted_qty": 0,
                    "packed_qty": 0,
                })

    return out


@frappe.whitelist()
def import_transfer_order_from_excel(file_url=None, sheet_name=None, create_new=1, submit=0):
    """
    Import Transfer Orders from Excel:
      - header sheet: WMS Transfer Order (or sheet_name)
      - item sheet: WMS Transfer Order Item
    """
    create_new = int(create_new) if create_new is not None else 1
    submit = int(submit) if submit is not None else 0

    errors: list[str] = []
    created: list[str] = []
    updated: list[str] = []
    per_to: list[dict] = []
    first_to = None

    try:
        header_sheet = sheet_name or SHEET_HEADER_DEFAULT

        header_rows = _excel_to_rows(file_url=file_url, sheet_name=header_sheet)
        if not header_rows or len(header_rows) < 2:
            return {
                "ok": False,
                "total_items": 0,
                "created": [],
                "updated": [],
                "errors": [f"Header sheet '{header_sheet}' must have a header row and at least one data row."],
                "first_to": None,
                "per_to": [],
            }

        item_rows = _excel_to_rows(file_url=file_url, sheet_name=SHEET_ITEM_DEFAULT)
        if not item_rows or len(item_rows) < 2:
            return {
                "ok": False,
                "total_items": 0,
                "created": [],
                "updated": [],
                "errors": [f"Item sheet '{SHEET_ITEM_DEFAULT}' must have a header row and at least one data row."],
                "first_to": None,
                "per_to": [],
            }

        h_headers = header_rows[0]
        h_data = header_rows[1:]

        i_headers = item_rows[0]
        i_data = item_rows[1:]

        # ------------------------
        # Parse header rows
        # ------------------------
        header_docs: list[dict] = []
        for row in h_data:
            h = _map_row(row, h_headers, TO_HEADER_MAP)
            if not h:
                continue

            # ignore fully empty rows
            if not any(v is not None and cstr(v).strip() != "" for v in h.values()):
                continue

            rd = h.get("required_date")
            if rd and hasattr(rd, "isoformat"):
                try:
                    h["required_date"] = getdate(rd)
                except Exception:
                    pass

            header_docs.append(h)

        if not header_docs:
            return {
                "ok": False,
                "total_items": 0,
                "created": [],
                "updated": [],
                "errors": ["No header rows found in header sheet."],
                "first_to": None,
                "per_to": [],
            }

        enrich_errors: list[str] = []
        for h in header_docs:
            enrich_errors.extend(_enrich_to_header(h))
        enrich_errors.extend(_validate_transfer_order_import_uniqueness(header_docs))
        if enrich_errors:
            return {
                "ok": False,
                "total_items": 0,
                "created": [],
                "updated": [],
                "errors": enrich_errors,
                "first_to": None,
                "per_to": [],
            }

        header_lookup = _build_header_lookup(header_docs)

        # ------------------------
        # Parse items from store columns
        # ------------------------
        items = _build_items_from_store_columns(i_headers, i_data)

        if not items:
            return {
                "ok": False,
                "total_items": 0,
                "created": [],
                "updated": [],
                "errors": [
                    _(
                        "No item rows found. Item sheet must be: "
                        "A=parent, B=item_code, C=remarks (keep this column even if empty), "
                        "D+=store qty columns. Removing column C shifts stores and imports zero lines."
                    )
                ],
                "first_to": None,
                "per_to": [],
            }

        # Group items by resolved header
        grouped: dict[str, list[dict]] = {}
        for it in items:
            p = cstr(it.get("parent") or "").strip()
            h = header_lookup.get(p)
            if not h:
                errors.append(
                    _(
                        "Item parent '{0}' not found in header (use to_title / shipment_number / asn name)."
                    ).format(p)
                )
                continue

            key = cstr(h.get("name") or h.get("to_title") or p).strip()
            grouped.setdefault(key, []).append(it)

        if not grouped:
            return {
                "ok": False,
                "total_items": 0,
                "created": [],
                "updated": [],
                "errors": errors or ["No valid items could be matched to headers."],
                "first_to": None,
                "per_to": [],
            }

        # ------------------------
        # Create/update docs
        # ------------------------
        total_items_imported = 0

        for key, its in grouped.items():
            h = header_lookup.get(key)
            if not h:
                for hh in header_docs:
                    if cstr(hh.get("to_title") or "").strip() == key:
                        h = hh
                        break

            if not h:
                errors.append(f"Internal: could not resolve header for key '{key}'.")
                continue

            header_name = cstr(h.get("name") or "").strip()
            to_title = cstr(h.get("to_title") or "").strip()
            asn = cstr(h.get("asn") or "").strip() or None
            status = cstr(h.get("status") or "Draft").strip()
            prepared_by = cstr(h.get("prepared_by") or "").strip() or frappe.session.user
            required_date = h.get("required_date") or None
            remarks = cstr(h.get("remarks") or "").strip() or None

            from_code = cstr(h.get("from_warehouse_code") or "").strip()
            from_wh = cstr(h.get("from_warehouse") or "").strip()
            from_code, from_wh = _resolve_from_warehouse(from_code, from_wh)

            existing = _find_existing_to(h)

            do_update = False
            if existing:
                if create_new == 0:
                    do_update = True
                else:
                    # create_new=1 but doc exists -> update to avoid duplicates
                    do_update = True

            if do_update and existing:
                doc = frappe.get_doc("WMS Transfer Order", existing)

                # Replace child table
                doc.items = []

                # Header fields
                doc.from_warehouse_code = from_code
                doc.from_warehouse = from_wh
                if to_title:
                    doc.to_title = to_title
                if asn:
                    doc.asn = asn
                if required_date:
                    doc.required_date = required_date
                if status:
                    doc.status = status
                doc.remarks = remarks
                doc.prepared_by = prepared_by

                for it in its:
                    doc.append("items", {
                        "item_code": it["item_code"],
                        "allocated_qty": flt(it.get("allocated_qty"), 2),
                        "store": (it.get("store") or "").strip(),
                        "sorted_qty": flt(it.get("sorted_qty"), 2) or 0,
                        "packed_qty": flt(it.get("packed_qty"), 2) or 0,
                        "remarks": it.get("remarks"),
                    })

                doc.total_allocated_qty = sum(flt(r.allocated_qty, 2) for r in doc.items)
                doc.items_count = len(doc.items)
                doc.flags.ignore_validate_update_after_submit = True
                doc.save(ignore_permissions=True)

                if submit and int(doc.docstatus) == 0:
                    try:
                        doc.submit()
                    except Exception:
                        errors.append(f"Failed to submit {doc.name}: {cstr(frappe.get_traceback())[:250]}")

                updated.append(doc.name)
                first_to = first_to or doc.name
                per_to.append({"to": doc.name, "items": len(doc.items), "mode": "updated"})
                total_items_imported += len(doc.items)

            else:
                doc = frappe.new_doc("WMS Transfer Order")
                doc.naming_series = getattr(doc, "naming_series", None) or "WMS-TO-.#####"

                doc.to_title = to_title or _next_to_title_mmddyy(required_date)
                doc.from_warehouse_code = from_code
                doc.from_warehouse = from_wh
                doc.asn = asn
                doc.required_date = required_date
                doc.status = status
                doc.remarks = remarks
                doc.prepared_by = prepared_by

                for it in its:
                    doc.append("items", {
                        "item_code": it["item_code"],
                        "allocated_qty": flt(it.get("allocated_qty"), 2),
                        "store": (it.get("store") or "").strip(),
                        "sorted_qty": flt(it.get("sorted_qty"), 2) or 0,
                        "packed_qty": flt(it.get("packed_qty"), 2) or 0,
                        "remarks": it.get("remarks"),
                    })

                doc.total_allocated_qty = sum(flt(r.allocated_qty, 2) for r in doc.items)
                doc.items_count = len(doc.items)

                doc.insert(ignore_permissions=True)

                if submit:
                    try:
                        doc.submit()
                    except Exception:
                        errors.append(f"Failed to submit {doc.name}: {cstr(frappe.get_traceback())[:250]}")

                created.append(doc.name)
                first_to = first_to or doc.name
                per_to.append({"to": doc.name, "items": len(doc.items), "mode": "created"})
                total_items_imported += len(doc.items)

        frappe.db.commit()

        ok = bool(created or updated)
        if not ok and not errors:
            errors.append(
                _(
                    "Import finished but no Transfer Order was created or updated. "
                    "Check parent column matches header to_title, store qty in columns D+, "
                    "and that Shipment (asn) exists in ERP."
                )
            )

        return {
            "ok": ok,
            "total_items": total_items_imported,
            "created": created,
            "updated": updated,
            "errors": errors,
            "first_to": first_to,
            "per_to": per_to,
            "sheets_used": {"header": header_sheet, "items": SHEET_ITEM_DEFAULT},
        }

    except Exception as e:
        frappe.db.rollback()
        frappe.log_error(title="WMS Transfer Order Import (Header+Store Columns)", message=frappe.get_traceback())
        return {
            "ok": False,
            "total_items": 0,
            "created": [],
            "updated": [],
            "errors": [cstr(e)],
            "first_to": None,
            "per_to": [],
        }
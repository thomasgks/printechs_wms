# -*- coding: utf-8 -*-
import frappe
from frappe.utils import cint, getdate, nowdate
import openpyxl
from printechs_wms.api.asn_import_utils import apply_header_totals, merge_duplicate_asn_item_rows, summarize_item_rows


@frappe.whitelist()
def import_wms_asn_excel(file_url: str, submit: int = 0):
    """
    Import WMS ASN + WMS ASN Item from Excel in one action.

    Excel sheets required:
      - WMS ASN
      - WMS ASN Item

    Supports your template headers (confirmed):
      WMS ASN:
        - default_receiving_warehouse_code
        - default_receiving_warehouse_name
      WMS ASN Item:
        - shipped_qty, received_qty, unit_cost, extended_cost, etc.

    Also supports alternate header:
      - warehouse_code  (as warehouse code)

    Mandatory fields handled (sets whatever exists on your ASN doctype):
      - default_receiving_warehouse / default_receiving_warehouse_name / receiving_warehouse
      - default_receiving_warehouse_code / warehouse_code / receiving_warehouse_code
    """

    if not file_url:
        frappe.throw("file_url is required")

    f = frappe.get_doc("File", {"file_url": file_url})
    path = f.get_full_path()

    wb = openpyxl.load_workbook(path, data_only=True)

    if "WMS ASN" not in wb.sheetnames or "WMS ASN Item" not in wb.sheetnames:
        frappe.throw("Excel must contain sheets: WMS ASN, WMS ASN Item")

    ws_asn = wb["WMS ASN"]
    ws_item = wb["WMS ASN Item"]

    asn_rows = list(ws_asn.values)
    item_rows = list(ws_item.values)

    if len(asn_rows) < 2:
        frappe.throw("'WMS ASN' sheet has no data")
    if len(item_rows) < 2:
        frappe.throw("'WMS ASN Item' sheet has no data")

    asn_headers = _norm_headers(asn_rows[0])
    item_headers = _norm_headers(item_rows[0])

    # Group items by parent ASN
    items_by_parent = {}
    for r in item_rows[1:]:
        if not _has_any_value(r):
            continue
        d = dict(zip(item_headers, r))
        parent = _s(d.get("parent"))
        if not parent:
            continue
        items_by_parent.setdefault(parent, []).append(d)

    created = []
    errors = []
    seen_shipment_in_file: dict[str, int] = {}

    for row_no, r in enumerate(asn_rows[1:], start=2):
        if not _has_any_value(r):
            continue

        d = dict(zip(asn_headers, r))

        if _is_skippable_template_row(d):
            continue

        supplier = _s(d.get("supplier"))
        asn_name = _resolve_asn_doc_name(d)
        shipment_no = _excel_shipment_number(d)

        if not asn_name:
            errors.append(
                {
                    "name": "(blank)",
                    "error": (
                        "Provide column 'name' (e.g. WMS-ASN-EXT-000022), "
                        "or 'shipment_number' (e.g. ASN-01112026), "
                        "or 'posting_date' for auto ASN-MMDDYYYY."
                    ),
                }
            )
            continue
        if not supplier:
            errors.append({"name": asn_name, "error": "Supplier is required"})
            continue

        try:
            ship_key = shipment_no or asn_name
            if ship_key:
                if ship_key in seen_shipment_in_file:
                    errors.append({
                        "name": asn_name,
                        "error": (
                            f"Duplicate Shipment Number '{ship_key}' in Excel "
                            f"(rows {seen_shipment_in_file[ship_key]} and {row_no})"
                        ),
                    })
                    continue
                seen_shipment_in_file[ship_key] = row_no

                from printechs_wms.api.wms_asn_validation import find_existing_wms_asn_for_import

                existing_asn = find_existing_wms_asn_for_import(
                    shipment_number=shipment_no or None,
                    purchase_order=_s(d.get("purchase_order")),
                    supplier=supplier,
                )
                if existing_asn:
                    errors.append({
                        "name": asn_name,
                        "error": (
                            f"Shipment Number '{ship_key}' already exists on WMS ASN {existing_asn}. "
                            "Import skipped to avoid duplicate ASN."
                        ),
                    })
                    continue

            if frappe.db.exists("WMS ASN", asn_name):
                errors.append({"name": asn_name, "error": "WMS ASN already exists"})
                continue

            asn = frappe.new_doc("WMS ASN")
            _apply_asn_naming_series(asn, asn_name)
            asn.name = asn_name

            # -----------------------------
            # HEADER FIELD MAPPING
            # -----------------------------
            _set_any(asn, ["supplier"], supplier)

            excel_posting_date = d.get("posting_date") or d.get("shipment_date")
            if excel_posting_date:
                _set_any(asn, ["posting_date", "shipment_date"], getdate(excel_posting_date))

            excel_expected = d.get("expected_arrival_date") or d.get("expected_arrival")
            if excel_expected:
                _set_any(asn, ["expected_arrival_date", "expected_arrival"], getdate(excel_expected))

            _set_any(asn, ["asn_title", "title"], d.get("asn_title"))
            _set_any(
                asn,
                ["shipment_number"],
                shipment_no or (asn_name if asn_name.startswith("ASN-") else None),
            )
            _set_any(asn, ["purchase_order", "purchase_order_no", "po"], d.get("purchase_order"))
            _set_any(asn, ["airway_bill_no", "airway_bill"], d.get("airway_bill_no") or d.get("airway_bill"))
            _set_any(asn, ["shipment_type"], d.get("shipment_type"))

            _set_any(asn, ["currency"], d.get("currency"))
            _set_any(asn, ["conversion_rate"], d.get("conversion_rate"))

            # -----------------------------
            # DEFAULT RECEIVING WAREHOUSE (MANDATORY)
            # template: default_receiving_warehouse_code + default_receiving_warehouse_name
            # -----------------------------
            raw_wh_name = _pick(d,
                "default_receiving_warehouse",
                "default_receiving_warehouse_name",   # TEMPLATE
                "receiving_warehouse",
                "receiving_warehouse_name",
            )

            raw_wh_code = _pick(d,
                "default_receiving_warehouse_code",   # TEMPLATE
                "receiving_warehouse_code",
                "warehouse_code",                     # your earlier file
            )

            wh_name, wh_code = _resolve_warehouse(wh_link=_s(raw_wh_name), wh_code=_s(raw_wh_code))

            if not wh_name or not wh_code:
                raise Exception(
                    "Default Receiving Warehouse is mandatory. "
                    f"Excel provided name='{_s(raw_wh_name)}', code='{_s(raw_wh_code)}'. "
                    f"Resolved name='{wh_name}', code='{wh_code}'. "
                    "Fix Excel value OR ensure Warehouse exists with matching docname/code."
                )

            # Set ALL possible fieldnames if they exist on your doctype
            _set_any(asn, ["default_receiving_warehouse", "receiving_warehouse"], wh_name)
            _set_any(asn, ["default_receiving_warehouse_name"], wh_name)  # in case your fieldname is *_name
            _set_any(asn, ["default_receiving_warehouse_code", "receiving_warehouse_code", "warehouse_code"], wh_code)

            # -----------------------------
            # ITEMS
            # -----------------------------
            raw_item_list = _items_for_asn_header(d, asn_name, items_by_parent)
            item_list, merge_info = merge_duplicate_asn_item_rows(raw_item_list)
            if not item_list:
                errors.append({"name": asn_name, "error": "No items found in 'WMS ASN Item' for this parent"})
                continue

            item_stats = summarize_item_rows(item_list)
            carton_audit = apply_header_totals(asn, d, item_stats)

            for it in item_list:
                item_code = _s(it.get("item_code"))
                shipped_qty = it.get("shipped_qty") or it.get("qty")
                received_qty = it.get("received_qty")

                if not item_code:
                    continue
                if shipped_qty in (None, ""):
                    continue

                child = asn.append("items", {})
                _set_any(child, ["item_code"], item_code)
                _set_any(child, ["shipped_qty", "qty"], cint(shipped_qty))
                if received_qty not in (None, ""):
                    _set_any(child, ["received_qty"], cint(received_qty))

                _set_any(child, ["uom"], it.get("uom"))
                _set_any(child, ["carton_id", "carton", "box_id"], it.get("carton_id") or it.get("carton") or it.get("box_id"))
                _set_any(child, ["unit_cost"], it.get("unit_cost"))
                _set_any(child, ["extended_cost"], it.get("extended_cost"))

            asn.insert(ignore_permissions=True)

            # DocType autoname is ASN-.#### — Frappe may ignore pre-set name; rename to Excel rule.
            if asn_name and asn.name != asn_name:
                frappe.rename_doc("WMS ASN", asn.name, asn_name, force=True, merge=False)
                asn = frappe.get_doc("WMS ASN", asn_name)

            if asn.meta.has_field("naming_series"):
                series = _naming_series_for_asn_name(asn.name)
                if series:
                    frappe.db.set_value("WMS ASN", asn.name, "naming_series", series, update_modified=False)

            if cint(submit):
                asn.submit()

            created.append({
                "docname": asn.name,
                "total_ctn": asn.get("total_ctn"),
                "distinct_cartons": item_stats.get("distinct_cartons"),
                "item_lines": item_stats.get("item_lines"),
                "carton_audit": carton_audit,
                "merge_info": merge_info,
            })

        except Exception as e:
            errors.append({"name": asn_name, "error": str(e)})

    frappe.db.commit()
    return {
        "status": "ok",
        "count": len(created),
        "created": created,
        "errors": errors,
        "note": (
            "total_ctn is auto-filled from distinct carton_id when Excel header total_ctn is blank. "
            "ASN name: use Excel 'name' if set; else 'shipment_number'; else ASN-MMDDYYYY from posting_date. "
            "Item parent may match any of those keys."
        ),
    }


# -----------------------------
# Helpers
# -----------------------------

def _norm_headers(headers):
    out = []
    for h in headers:
        h = "" if h is None else str(h)
        out.append(h.strip().lower().replace(" ", "_"))
    return out

def _has_any_value(row):
    if not row:
        return False
    for v in row:
        if v not in (None, "", " "):
            return True
    return False


def _is_skippable_template_row(d: dict) -> bool:
    """
    Ignore template placeholder rows (e.g. name='.' only).
    Without this, '.' is ignored for naming and posting_date defaults to today → false ASN row + Supplier error.
    """
    raw_name = _s(d.get("name"))
    if raw_name in (".", "-", "...", "—") and not _pick(
        d,
        "supplier",
        "shipment_number",
        "shipment_no",
        "posting_date",
        "shipment_date",
        "purchase_order",
        "default_receiving_warehouse_code",
        "default_receiving_warehouse_name",
    ):
        return True
    if not _pick(
        d,
        "name",
        "supplier",
        "shipment_number",
        "shipment_no",
        "posting_date",
        "shipment_date",
        "purchase_order",
    ):
        return True
    return False


def _s(v):
    return ("" if v is None else str(v)).strip()


def _naming_series_for_asn_name(asn_name: str) -> str:
    if asn_name.startswith("WMS-ASN-EXT-"):
        return "WMS-ASN-EXT-.#####"
    if asn_name.startswith("ASN-"):
        return "ASN-.####"
    return "WMS-ASN-EXT-.#####"


def _apply_asn_naming_series(asn, asn_name: str) -> None:
    series = _naming_series_for_asn_name(asn_name)
    if asn.meta.has_field("naming_series"):
        asn.naming_series = series


def _excel_shipment_number(d: dict) -> str:
    return _s(_pick(d, "shipment_number", "shipment_no", "asn_title"))


def _asn_name_from_posting_date(posting_date=None) -> str:
    """Auto name ASN-MMDDYYYY (e.g. ASN-11012026 for 11/1/2026)."""
    d = getdate(posting_date or nowdate())
    base = f"ASN-{d.strftime('%m%d%Y')}"
    if not frappe.db.exists("WMS ASN", base):
        return base
    for n in range(2, 1000):
        candidate = f"{base}-{n:02d}"
        if not frappe.db.exists("WMS ASN", candidate):
            return candidate
    return base


def _resolve_asn_doc_name(d: dict) -> str:
    """
    ERP WMS ASN document name:
      1) Excel name when set (e.g. WMS-ASN-EXT-000022)
      2) Else shipment_number (e.g. ASN-01112026)
      3) Else ASN-MMDDYYYY from posting_date / shipment_date
    Placeholder name '.' is ignored (leave row blank or delete it).
    """
    raw_name = _s(d.get("name"))
    if raw_name in (".", "-", "...", "—"):
        raw_name = ""
    if raw_name:
        return raw_name
    ship = _excel_shipment_number(d)
    if ship:
        return ship
    posting = d.get("posting_date") or d.get("shipment_date")
    return _asn_name_from_posting_date(posting)


def _items_for_asn_header(d: dict, resolved_name: str, items_by_parent: dict) -> list:
    """Match item rows by parent = name, resolved doc name, or shipment_number."""
    keys: list[str] = []
    for k in (_s(d.get("name")), resolved_name, _excel_shipment_number(d)):
        if k in (".", "-", "...", "—"):
            continue
        if k and k not in keys:
            keys.append(k)
    for k in keys:
        rows = items_by_parent.get(k)
        if rows:
            return rows
    return []

def _pick(d: dict, *keys):
    """Return first non-empty value from dict for given keys."""
    for k in keys:
        v = d.get(k)
        if v not in (None, "", " "):
            return v
    return ""

def _set_any(doc, candidates, value):
    """Set first existing field from candidate list."""
    if value in (None, ""):
        return
    for f in candidates:
        try:
            if doc.meta.has_field(f):
                doc.set(f, value)
                return
        except Exception:
            continue

def _resolve_warehouse(wh_link: str = "", wh_code: str = ""):
    """Return active (warehouse_docname, warehouse_code)."""
    from printechs_wms.api.warehouse import resolve_warehouse_pair

    return resolve_warehouse_pair(wh_link, wh_code)

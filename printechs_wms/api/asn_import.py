# -*- coding: utf-8 -*-
import frappe
from frappe.utils import cint, getdate
import openpyxl
from printechs_wms.api.asn_import_utils import apply_header_totals, merge_duplicate_asn_item_rows, summarize_item_rows


ASN_DT = "WMS ASN"
ASN_ITEM_DT = "WMS ASN Item"


@frappe.whitelist()
def import_wms_asn_excel(file_url: str, submit: int = 0):
    """
    Import WMS ASN + WMS ASN Item from Excel in one action.

    Excel must contain sheets:
      - WMS ASN
      - WMS ASN Item

    REQUIREMENT IMPLEMENTED:
      - Excel column 'name' is used to populate ERPNext title
      - ERPNext document name will follow normal naming series unless you explicitly set it

    Warehouse mapping supported:
      - default_receiving_warehouse (Warehouse docname)
      - default_receiving_warehouse_code (Warehouse.code)

    Excel headers supported:
      - default_receiving_warehouse_name   -> treated as default_receiving_warehouse
      - warehouse_code                     -> treated as default_receiving_warehouse_code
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

    # Build items grouped by parent ASN reference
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

        excel_name = _s(d.get("name"))      # Excel source value
        supplier = _s(d.get("supplier"))

        if not excel_name:
            errors.append({
                "name": "(blank)",
                "error": "Column 'name' is required in WMS ASN sheet because it is used as Title"
            })
            continue

        if not supplier:
            errors.append({
                "name": excel_name,
                "error": "Supplier is required"
            })
            continue

        try:
            shipment_ref = _s(
                d.get("asn_title") or d.get("shipment_number") or d.get("shipment_no")
            )
            purchase_order = _s(d.get("purchase_order"))

            if shipment_ref:
                if shipment_ref in seen_shipment_in_file:
                    errors.append({
                        "name": excel_name,
                        "error": (
                            f"Duplicate Shipment Number '{shipment_ref}' in Excel "
                            f"(rows {seen_shipment_in_file[shipment_ref]} and {row_no})"
                        ),
                    })
                    continue
                seen_shipment_in_file[shipment_ref] = row_no

                from printechs_wms.api.wms_asn_validation import find_existing_wms_asn_for_import

                existing_asn = find_existing_wms_asn_for_import(
                    shipment_number=shipment_ref,
                    purchase_order=purchase_order,
                    supplier=supplier,
                )
                if existing_asn:
                    errors.append({
                        "name": excel_name,
                        "error": (
                            f"Shipment Number '{shipment_ref}' already exists on WMS ASN {existing_asn}. "
                            "Import skipped to avoid duplicate ASN."
                        ),
                    })
                    continue

            asn = frappe.new_doc(ASN_DT)

            # -----------------------------
            # HEADER FIELD MAPPING
            # -----------------------------
            _set_any(asn, ["supplier"], supplier)

            # Dates
            excel_posting_date = d.get("posting_date") or d.get("shipment_date")
            if excel_posting_date:
                _set_any(asn, ["shipment_date", "posting_date"], getdate(excel_posting_date))

            excel_expected = d.get("expected_arrival_date") or d.get("expected_arrival")
            if excel_expected:
                _set_any(asn, ["expected_arrival", "expected_arrival_date"], getdate(excel_expected))

            # Shipment Number (Excel asn_title / shipment_number); PO fallback for uniqueness
            _set_any(asn, ["shipment_number"], shipment_ref or None)

            # Purchase Order
            _set_any(asn, ["purchase_order", "purchase_order_no", "po"], purchase_order or d.get("purchase_order"))

            # Airway Bill
            _set_any(asn, ["airway_bill", "airway_bill_no"], d.get("airway_bill_no") or d.get("airway_bill"))

            # Shipment Type
            _set_any(asn, ["shipment_type"], d.get("shipment_type"))

            # Currency / rate / totals
            _set_any(asn, ["currency"], d.get("currency"))
            _set_any(asn, ["conversion_rate"], d.get("conversion_rate"))

            # Status
            _set_any(asn, ["status"], d.get("status") or "Draft")

            # -------------------------------------------------------
            # TITLE MAPPING: ERPNext title = Excel "name"
            # -------------------------------------------------------
            _set_any(asn, ["title", "asn_title"], excel_name)

            # Optional: keep original Excel asn_title in another field only if needed
            # If you want, uncomment below and map it to a custom field
            # _set_any(asn, ["excel_asn_title"], d.get("asn_title"))

            # -----------------------------
            # DEFAULT RECEIVING WAREHOUSE (MANDATORY)
            # -----------------------------
            wh_link = _s(
                d.get("default_receiving_warehouse")
                or d.get("default_receiving_warehouse_name")
                or d.get("receiving_warehouse")
                or d.get("receiving_warehouse_name")
            )

            wh_code = _s(
                d.get("default_receiving_warehouse_code")
                or d.get("receiving_warehouse_code")
                or d.get("warehouse_code")
            )

            wh_name, wh_code_final = _resolve_warehouse(wh_link=wh_link, wh_code=wh_code)

            if not wh_name or not wh_code_final:
                raise Exception(
                    "Default Receiving Warehouse is mandatory. "
                    "Provide 'default_receiving_warehouse_name' (Warehouse docname) "
                    "or 'warehouse_code' (Warehouse.code) in Excel."
                )

            _set_any(asn, ["default_receiving_warehouse"], wh_name)
            _set_any(asn, ["default_receiving_warehouse_code"], wh_code_final)

            # -----------------------------
            # ITEMS
            # -----------------------------
            raw_item_list = items_by_parent.get(excel_name, [])
            item_list, merge_info = merge_duplicate_asn_item_rows(raw_item_list)
            if not item_list:
                errors.append({
                    "name": excel_name,
                    "error": "No items found in 'WMS ASN Item' for this parent"
                })
                continue

            item_stats = summarize_item_rows(item_list)
            carton_audit = apply_header_totals(asn, d, item_stats)

            item_table_field = _get_child_table_fieldname(asn, ASN_ITEM_DT)
            if not item_table_field:
                raise Exception(
                    f"Cannot find child table field in '{ASN_DT}' pointing to '{ASN_ITEM_DT}'. "
                    f"Open DocType '{ASN_DT}' and confirm the Table field Options = '{ASN_ITEM_DT}'."
                )

            for it in item_list:
                item_code = _s(it.get("item_code"))
                qty = it.get("qty") or it.get("shipped_qty")

                if not item_code:
                    continue
                if qty in (None, ""):
                    continue

                child = asn.append(item_table_field, {})
                _set_any(child, ["item_code"], item_code)
                _set_any(child, ["shipped_qty", "qty"], cint(qty))
                _set_any(child, ["uom"], it.get("uom"))
                _set_any(child, ["carton_id", "carton", "box_id"], it.get("carton_id"))
                _set_any(child, ["po_item_reference", "po_detail", "purchase_order_item"], it.get("po_item_reference"))

            # Insert + optional submit
            # IMPORTANT:
            # We do NOT set asn.name = excel_name
            # So ERPNext keeps its own naming series
            asn.insert(ignore_permissions=True)

            if cint(submit):
                asn.submit()

            created.append({
                "docname": asn.name,
                "title": asn.get("title") or asn.get("asn_title") or "",
                "total_ctn": asn.get("total_ctn"),
                "distinct_cartons": item_stats.get("distinct_cartons"),
                "item_lines": item_stats.get("item_lines"),
                "carton_audit": carton_audit,
                "merge_info": merge_info,
            })

        except Exception as e:
            errors.append({
                "name": excel_name,
                "error": str(e)
            })

    frappe.db.commit()
    return {
        "status": "ok",
        "count": len(created),
        "created": created,
        "errors": errors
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


def _s(v):
    return ("" if v is None else str(v)).strip()


def _set_any(doc, candidates, value):
    """Set first existing field from candidate list."""
    if value in (None, ""):
        return
    for f in candidates:
        try:
            if doc.meta and doc.meta.has_field(f):
                doc.set(f, value)
                return
        except Exception:
            continue


def _get_child_table_fieldname(parent_doc, child_dt: str) -> str:
    """
    Return the Table fieldname on parent_doc which has options == child_dt.
    If multiple, returns the first match.
    """
    try:
        meta = parent_doc.meta
        for df in meta.fields:
            if not df:
                continue
            if df.fieldtype == "Table" and (df.options or "").strip() == child_dt:
                return df.fieldname

        # fallback: if only one Table field exists, use it
        table_fields = [df.fieldname for df in meta.fields if df and df.fieldtype == "Table"]
        if len(table_fields) == 1:
            return table_fields[0]

    except Exception:
        pass

    return ""


def _resolve_warehouse(wh_link: str = "", wh_code: str = ""):
    """Return active (warehouse_docname, warehouse_code)."""
    from printechs_wms.api.warehouse import resolve_warehouse_pair

    return resolve_warehouse_pair(wh_link, wh_code)
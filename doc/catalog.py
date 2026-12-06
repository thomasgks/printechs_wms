"""
ERPNext backend — WMS catalog zip export
========================================
Implemented in:
  printechs_wms/printechs_wms/api/catalog.py
See doc/CATALOG_EXPORT_API.md

Registers:
  - printechs_wms.api.catalog.generate_catalog_export
  - printechs_wms.api.catalog.get_catalog_export_status

Desktop downloads that zip once, then bulk-imports:
  manifest.json
  item_groups.json
  items.jsonl
  stock.jsonl   (item, qty, warehouse, location/bin, carton)

Also works offline:
  bench --site <site> execute printechs_wms.api.catalog.export_catalog_bundle_cli --kwargs "{'company': 'Mohammed Abdullah Almousa Trading Company', 'warehouse': 'Main Warehouse - MAATC'}"
"""

from __future__ import annotations

import json
import os
import zipfile
from datetime import datetime
from typing import Any

import frappe
from frappe import _
from frappe.utils import cint, flt, get_site_path, now_datetime

EXPORT_STATUS_KEY = "printechs_wms_catalog_export_status"
BUNDLE_VERSION = "1.0"
STOCK_DOCTYPE = "WMS Stock Balance"


@frappe.whitelist()
def generate_catalog_export(company: str = "", warehouse: str = "", background: int = 1):
    """Start (or return) a WMS catalog zip for Desktop bulk import."""
    company = (company or "").strip()
    warehouse = (warehouse or "").strip()

    status = _read_export_status(company, warehouse)
    if status.get("status") == "ready" and status.get("file_url"):
        return status

    if cint(background):
        if status.get("status") == "running":
            return status

        _write_export_status(company, warehouse, {"status": "queued"})
        frappe.enqueue(
            "printechs_wms.api.catalog._build_catalog_export_job",
            queue="long",
            timeout=3600,
            company=company,
            warehouse=warehouse,
            job_name=f"printechs_wms_catalog_export_{_status_cache_key(company, warehouse)}",
        )
        return _read_export_status(company, warehouse)

    return _build_catalog_export_job(company, warehouse)


@frappe.whitelist()
def get_catalog_export_status(company: str = "", warehouse: str = ""):
    """Poll export progress until status=ready."""
    return _read_export_status((company or "").strip(), (warehouse or "").strip())


def _build_catalog_export_job(company: str, warehouse: str) -> dict[str, Any]:
    started = now_datetime()
    try:
        _write_export_status(
            company,
            warehouse,
            {"status": "running", "started_at": str(started)},
        )

        zip_path, counts = _export_catalog_bundle_files(company, warehouse)
        file_doc = _attach_zip_to_site(zip_path)

        result = {
            "status": "ready",
            "file_url": file_doc.file_url,
            "file_name": file_doc.file_name,
            "started_at": str(started),
            "finished_at": str(now_datetime()),
            **counts,
        }
        _write_export_status(company, warehouse, result)
        return result
    except Exception:
        frappe.log_error(title="WMS catalog export failed")
        _write_export_status(
            company,
            warehouse,
            {
                "status": "failed",
                "error": frappe.get_traceback(),
                "finished_at": str(now_datetime()),
            },
        )
        raise


def _export_catalog_bundle_files(company: str, warehouse: str) -> tuple[str, dict[str, int]]:
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    safe_wh = "".join(ch if ch.isalnum() or ch in "-_" else "_" for ch in (warehouse or "all"))[:40]
    base_name = f"wms_catalog_{safe_wh}_{timestamp}"
    export_root = os.path.join(get_site_path(), "private", "files", "wms_catalog_exports")
    os.makedirs(export_root, exist_ok=True)
    bundle_dir = os.path.join(export_root, base_name)
    os.makedirs(bundle_dir, exist_ok=True)

    item_groups = _fetch_item_groups()
    stock, missing_location_codes = _fetch_stock(company, warehouse)
    soh_item_codes = sorted({row["item_code"] for row in stock} | missing_location_codes)
    items = _fetch_items(soh_item_codes)

    counts = {
        "item_groups_count": len(item_groups),
        "items_count": len(items),
        "stock_count": len(stock),
        "items_without_wms_location_count": len(missing_location_codes),
        "soh_only": 1,
    }

    manifest = {
        "server_time": str(now_datetime()),
        "company": company,
        "warehouse": warehouse,
        "export_version": BUNDLE_VERSION,
        "kind": "wms_catalog",
        "soh_filter": "qty > 0",
        **counts,
    }

    _write_json(os.path.join(bundle_dir, "manifest.json"), manifest)
    _write_json(os.path.join(bundle_dir, "item_groups.json"), item_groups)
    _write_jsonl(os.path.join(bundle_dir, "items.jsonl"), items)
    _write_jsonl(os.path.join(bundle_dir, "stock.jsonl"), stock)

    zip_path = os.path.join(export_root, f"{base_name}.zip")
    with zipfile.ZipFile(zip_path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for file_name in ("manifest.json", "item_groups.json", "items.jsonl", "stock.jsonl"):
            zf.write(os.path.join(bundle_dir, file_name), arcname=file_name)

    return zip_path, counts


def _fetch_item_groups() -> list[dict[str, Any]]:
    rows = frappe.get_all(
        "Item Group",
        fields=["name", "parent_item_group", "is_group"],
        order_by="name",
    )
    return [
        {
            "name": row.name,
            "parent_item_group": row.parent_item_group,
            "is_group": cint(row.is_group),
        }
        for row in rows
    ]


def _fetch_items(item_codes: list[str] | None = None) -> list[dict[str, Any]]:
    columns = set(frappe.db.get_table_columns("Item") or [])
    select = [
        "i.name AS item_code",
        "i.item_name",
        "i.item_group",
        "i.brand",
        "i.stock_uom",
        "i.is_stock_item",
        "i.disabled",
        "i.modified",
    ]
    for field in ("color", "size", "year", "season", "custom_wms_modified", "barcode"):
        if field in columns:
            select.append(f"i.`{field}`")

    values: dict[str, Any] = {}
    code_filter = ""
    if item_codes is not None:
        if not item_codes:
            return []
        values["item_codes"] = item_codes
        code_filter = "AND i.name IN %(item_codes)s"

    rows = frappe.db.sql(
        f"""
        SELECT {", ".join(select)}
        FROM `tabItem` i
        WHERE IFNULL(i.disabled, 0) = 0
          {code_filter}
        ORDER BY i.name
        """,
        values,
        as_dict=True,
    )

    barcodes = _fetch_primary_barcodes()
    result: list[dict[str, Any]] = []
    for row in rows:
        code = (row.item_code or "").strip()
        if not code:
            continue
        result.append(
            {
                "item_code": code,
                "item_name": (row.item_name or code).strip(),
                "item_group": row.item_group,
                "brand": row.get("brand"),
                "color": row.get("color"),
                "size": row.get("size"),
                "year": row.get("year"),
                "season": row.get("season"),
                "stock_uom": row.get("stock_uom"),
                "is_stock_item": cint(row.get("is_stock_item")),
                "disabled": cint(row.get("disabled")),
                "barcode": (row.get("barcode") or barcodes.get(code) or "").strip() or None,
                "custom_wms_modified": str(row.get("custom_wms_modified") or "") or None,
                "modified": str(row.get("modified") or "") or None,
            }
        )
    return result


def _fetch_primary_barcodes() -> dict[str, str]:
    if not frappe.db.exists("DocType", "Item Barcode"):
        return {}
    rows = frappe.db.sql(
        """
        SELECT parent, barcode
        FROM `tabItem Barcode`
        WHERE IFNULL(barcode, '') != ''
        ORDER BY parent, idx
        """,
        as_dict=True,
    )
    mapping: dict[str, str] = {}
    for row in rows:
        parent = (row.parent or "").strip()
        if parent and parent not in mapping:
            mapping[parent] = (row.barcode or "").strip()
    return mapping


def _fetch_stock(company: str, warehouse: str) -> tuple[list[dict[str, Any]], set[str]]:
    if frappe.db.exists("DocType", STOCK_DOCTYPE):
        return _fetch_wms_stock_balance(company, warehouse)
    return _fetch_bin_stock(warehouse)


def _fetch_wms_stock_balance(company: str, warehouse: str) -> tuple[list[dict[str, Any]], set[str]]:
    columns = set(frappe.db.get_table_columns(STOCK_DOCTYPE) or [])
    item_col = _pick_column(columns, "item_code", "item")
    qty_col = _pick_column(columns, "qty", "balance_qty", "actual_qty")
    loc_col = _pick_column(columns, "location", "bin_location", "wms_bin", "bin")
    carton_col = _pick_column(columns, "carton", "carton_id")
    warehouse_col = _pick_column(columns, "warehouse")
    reserved_col = _pick_column(columns, "reserved_qty")
    txn_col = _pick_column(columns, "last_txn_datetime", "modified")
    company_col = _pick_column(columns, "company")

    if not item_col or not qty_col:
        frappe.throw(_("WMS Stock Balance is missing item/qty columns."))

    select = [
        f"`{item_col}` AS item_code",
        f"`{qty_col}` AS qty",
    ]
    if loc_col:
        select.append(f"`{loc_col}` AS location")
    if carton_col:
        select.append(f"`{carton_col}` AS carton")
    if warehouse_col:
        select.append(f"`{warehouse_col}` AS warehouse")
    if reserved_col:
        select.append(f"`{reserved_col}` AS reserved_qty")
    if txn_col:
        select.append(f"`{txn_col}` AS last_txn_datetime")

    filters = ["1=1"]
    values: dict[str, Any] = {}
    if company and company_col:
        filters.append(f"`{company_col}` = %(company)s")
        values["company"] = company
    if warehouse and warehouse_col:
        filters.append(f"`{warehouse_col}` = %(warehouse)s")
        values["warehouse"] = warehouse

    rows = frappe.db.sql(
        f"""
        SELECT {", ".join(select)}
        FROM `tab{STOCK_DOCTYPE}`
        WHERE {" AND ".join(filters)}
        """,
        values,
        as_dict=True,
    )

    result: list[dict[str, Any]] = []
    missing_location: set[str] = set()
    for row in rows:
        item_code = (row.item_code or "").strip()
        if not item_code:
            continue
        qty = flt(row.get("qty"))
        if qty <= 0:
            continue
        location = (row.get("location") or "").strip()
        if not location:
            missing_location.add(item_code)
            continue
        result.append(
            {
                "item_code": item_code,
                "warehouse": (row.get("warehouse") or warehouse or "").strip(),
                "location": location,
                "carton": (row.get("carton") or "").strip(),
                "qty": qty,
                "reserved_qty": flt(row.get("reserved_qty")),
                "last_txn_datetime": str(row.get("last_txn_datetime") or "") or None,
            }
        )
    located = {row["item_code"] for row in result}
    missing_location -= located
    return result, missing_location


def _fetch_bin_stock(warehouse: str) -> tuple[list[dict[str, Any]], set[str]]:
    values: dict[str, Any] = {}
    warehouse_filter = ""
    if warehouse:
        warehouse_filter = "AND warehouse = %(warehouse)s"
        values["warehouse"] = warehouse

    rows = frappe.db.sql(
        f"""
        SELECT item_code, warehouse, actual_qty AS qty
        FROM `tabBin`
        WHERE IFNULL(actual_qty, 0) != 0
          {warehouse_filter}
        """,
        values,
        as_dict=True,
    )
    located = [
        {
            "item_code": (row.item_code or "").strip(),
            "warehouse": (row.warehouse or "").strip(),
            "location": (row.warehouse or "").strip(),
            "carton": "",
            "qty": flt(row.qty),
            "reserved_qty": 0,
        }
        for row in rows
        if (row.item_code or "").strip() and flt(row.qty) > 0
    ]
    return located, set()


def _pick_column(columns: set[str], *candidates: str) -> str | None:
    lookup = {name.lower(): name for name in columns}
    for candidate in candidates:
        if candidate.lower() in lookup:
            return lookup[candidate.lower()]
    return None


def _write_json(path: str, payload: Any) -> None:
    with open(path, "w", encoding="utf-8") as handle:
        json.dump(payload, handle, ensure_ascii=False, indent=2)


def _write_jsonl(path: str, rows: list[dict[str, Any]]) -> None:
    with open(path, "w", encoding="utf-8") as handle:
        for row in rows:
            handle.write(json.dumps(row, ensure_ascii=False))
            handle.write("\n")


def _attach_zip_to_site(zip_path: str):
    file_name = os.path.basename(zip_path)
    with open(zip_path, "rb") as handle:
        file_doc = frappe.get_doc(
            {
                "doctype": "File",
                "file_name": file_name,
                "is_private": 0,
                "content": handle.read(),
            }
        )
        file_doc.save(ignore_permissions=True)
    return file_doc


def _status_cache_key(company: str, warehouse: str) -> str:
    return f"{company or 'all'}::{warehouse or 'all'}"


def _read_export_status(company: str, warehouse: str) -> dict[str, Any]:
    cache = frappe.cache()
    key = _status_cache_key(company, warehouse)
    value = cache.get_value(EXPORT_STATUS_KEY) or {}
    if isinstance(value, bytes):
        value = json.loads(value.decode("utf-8"))
    if not isinstance(value, dict):
        value = {}
    return value.get(key, {"status": "idle"})


def _write_export_status(company: str, warehouse: str, payload: dict[str, Any]) -> None:
    cache = frappe.cache()
    key = _status_cache_key(company, warehouse)
    value = cache.get_value(EXPORT_STATUS_KEY) or {}
    if isinstance(value, bytes):
        value = json.loads(value.decode("utf-8"))
    if not isinstance(value, dict):
        value = {}
    value[key] = payload
    cache.set_value(EXPORT_STATUS_KEY, value)


def export_catalog_bundle_cli(
    company: str = "",
    warehouse: str = "",
):
    """
    bench --site <site> execute printechs_wms.api.catalog.export_catalog_bundle_cli --kwargs "{'company': '...', 'warehouse': '...'}"
    """
    result = _build_catalog_export_job(company, warehouse)
    print(json.dumps(result, indent=2, default=str))
    return result

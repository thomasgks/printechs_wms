# -*- coding: utf-8 -*-
from __future__ import annotations

import frappe
from frappe import _
from frappe.utils import now_datetime, getdate

# ============================================================
# CONFIG
# ============================================================

API_VERSION = "asn_pr_grouped_batch_v1"

WMS_BATCH_TAG_PREFIX = "WMS-BATCH:"
WMS_ASN_TAG_PREFIX = "WMS-ASN:"

ASN_DOCTYPE = "WMS ASN"
ASN_ITEM_DOCTYPE = "WMS ASN Item"

# Rate rounding precision used for grouping (prevents float/precision duplicates)
RATE_GROUP_PRECISION = 6

# If True: group by item_code ONLY (single line per item, uses weighted avg rate)
# If False: group by item_code + rounded rate
GROUP_BY_ITEM_ONLY = False


# ============================================================
# HELPERS
# ============================================================

def _get_payload() -> dict:
    data = dict(frappe.form_dict or {})
    try:
        j = frappe.request.get_json(silent=True)
        if isinstance(j, dict):
            data.update(j)
    except Exception:
        pass
    return data


def _get_meta_safe(doctype: str):
    try:
        return frappe.get_meta(doctype, ignore_permissions=True)
    except TypeError:
        return frappe.get_meta(doctype)
    except Exception:
        return frappe.get_meta(doctype)


def _has_field(doctype: str, fieldname: str) -> bool:
    try:
        return _get_meta_safe(doctype).has_field(fieldname)
    except Exception:
        return False


def _set_if_exists(doc, fieldname: str, value):
    """Set a field only if it exists in that DocType."""
    if value is None:
        return
    if _has_field(doc.doctype, fieldname):
        doc.set(fieldname, value)


def _safe_set_shipment_reference(doc, fieldname: str, value) -> None:
    """
    Set shipment on PR / PR Item without LinkValidationError.

    WMS ASN ``shipment_number`` (e.g. ASN-01112026) is a business id. On many sites
    ``custom_shipment_no`` / ``shipment_no`` are **Link → Shipment Master** (SHIP-…).
    Only set Link fields when that document exists; always set Data / Small Text fields.
    """
    value = _cstr(value).strip()
    if not value or not _has_field(doc.doctype, fieldname):
        return
    df = _get_meta_safe(doc.doctype).get_field(fieldname)
    if not df:
        return
    if df.fieldtype == "Link" and df.options:
        if not frappe.db.exists(df.options, value):
            return
    doc.set(fieldname, value)


def _apply_shipment_from_asn_to_pr_header(pr, asn_no: str) -> None:
    """Copy ASN shipment reference onto PR header fields when safe."""
    shipment_no = _resolve_shipment_no_from_asn(asn_no)
    if not shipment_no:
        return
    for fieldname in (
        "custom_shipment_no",
        "custom_wms_shipment_number",
        "shipment_number",
        "custom_shipment_number",
    ):
        _safe_set_shipment_reference(pr, fieldname, shipment_no)


def _shipment_value_for_pr_item(asn_no: str, fieldname: str = "shipment_no") -> str | None:
    """Return shipment string for item row only if safe for that field's type."""
    shipment_no = _resolve_shipment_no_from_asn(asn_no)
    if not shipment_no or not _has_field("Purchase Receipt Item", fieldname):
        return None
    df = _get_meta_safe("Purchase Receipt Item").get_field(fieldname)
    if not df:
        return None
    if df.fieldtype == "Link" and df.options:
        if not frappe.db.exists(df.options, shipment_no):
            return None
    return shipment_no


def _as_flt(v, default=0.0) -> float:
    try:
        return float(v or 0)
    except Exception:
        return default


def _as_int(v, default=0) -> int:
    try:
        return int(v)
    except Exception:
        return default


def _cstr(v) -> str:
    if v is None:
        return ""
    return str(v).strip()


def _is_grouped_batch_mode(payload: dict) -> bool:
    mode = _cstr(payload.get("mode")).lower()
    policy = _cstr(payload.get("pr_group_policy")).lower()
    return mode == "grouped" or policy == "batch"


def _parse_pr_lines(payload: dict) -> list[dict]:
    raw = payload.get("lines")
    if raw is None:
        raw = payload.get("items")
    if isinstance(raw, str):
        try:
            raw = frappe.parse_json(raw)
        except Exception:
            raw = []
    return raw if isinstance(raw, list) else []


def _batch_tag(pr_group_key: str) -> str:
    return f"{WMS_BATCH_TAG_PREFIX}{pr_group_key}"


def _find_purchase_receipt_for_batch_tag(tag: str) -> str | None:
    """Idempotency: one PR per WMS batch tag (draft or submitted)."""
    if not tag:
        return None

    for field in ("description", "custom_wms_batch_tag", "custom_description"):
        if _has_field("Purchase Receipt", field):
            name = frappe.db.get_value(
                "Purchase Receipt",
                {field: tag, "docstatus": ["!=", 2]},
                "name",
                order_by="modified desc",
            )
            if name:
                return name

    return frappe.db.get_value(
        "Purchase Receipt",
        {"docstatus": ["!=", 2], "remarks": ["like", f"%{tag}%"]},
        "name",
        order_by="modified desc",
    )


def _acquire_batch_lock(pr_group_key: str) -> str | None:
    lock_name = f"wms_pr_batch_lock::{pr_group_key}"
    try:
        got = frappe.db.sql("SELECT GET_LOCK(%s, %s) AS got", (lock_name, 10), as_dict=True)
        if got and int(got[0].get("got") or 0) == 1:
            return lock_name
    except Exception:
        return None
    frappe.throw(_("Could not acquire lock for batch {0}. Please retry.").format(pr_group_key))


def _release_batch_lock(lock_name: str | None):
    if not lock_name:
        return
    try:
        frappe.db.sql("SELECT RELEASE_LOCK(%s)", (lock_name,))
    except Exception:
        pass


def _rate_for_asn_line(asn_no: str, item_code: str, carton_id: str) -> float:
    from printechs_wms.api.asn_partial_purchase_receipt import _resolve_asn_item_row

    row = _resolve_asn_item_row(asn_no, {"item_code": item_code, "carton_id": carton_id})
    if row:
        return _as_flt(row.get("unit_cost"))
    return 0.0


def _set_carton_on_pr_item(item_row: dict, carton_id: str):
    if not carton_id:
        return
    for fn in ("custom_carton_id", "carton_id", "custom_carton", "carton"):
        if _has_field("Purchase Receipt Item", fn):
            item_row[fn] = carton_id
            return


def _pr_has_line(pr_doc, item_code: str, carton_id: str, qty: float) -> bool:
    """True if PR already contains matching item (+ carton when field exists)."""
    carton_field = None
    for fn in ("custom_carton_id", "carton_id", "custom_carton", "carton"):
        if _has_field("Purchase Receipt Item", fn):
            carton_field = fn
            break

    for row in pr_doc.items or []:
        if row.item_code != item_code:
            continue
        if abs(_as_flt(row.qty) - qty) > 1e-9:
            continue
        if carton_field:
            if _cstr(row.get(carton_field)) == _cstr(carton_id):
                return True
        elif not carton_id:
            return True
    return False


def _tag_pr_for_wms_batch(pr, tag: str):
    tagged = False
    for field in ("description", "custom_wms_batch_tag", "custom_description"):
        if _has_field(pr.doctype, field):
            pr.set(field, tag)
            tagged = True
            break
    existing = _cstr(pr.get("remarks"))
    if tag not in existing:
        pr.remarks = f"{existing}\n{tag}".strip() if existing else tag


def _default_grouped_pr_title(
    *,
    supplier: str,
    asn_no: str,
    pr_group_key: str | None = None,
    explicit_title: str | None = None,
) -> str | None:
    """Desk list Title: default supplier (legacy) or shipment / ASN label."""
    if explicit_title:
        return explicit_title
    ship = _resolve_shipment_no_from_asn(asn_no)
    if ship:
        return f"{supplier} — {ship}" if supplier else ship
    if supplier:
        return supplier
    if pr_group_key:
        return f"WMS batch {pr_group_key}"
    return asn_no or None


def _tag_pr_for_wms_asn(pr, asn_no: str):
    """Idempotent remark tag so backfill / support can recover ASN from grouped PRs."""
    asn_no = _cstr(asn_no)
    if not asn_no:
        return
    tag = f"{WMS_ASN_TAG_PREFIX}{asn_no}"
    existing = _cstr(pr.get("remarks"))
    if tag not in existing:
        pr.remarks = f"{existing}\n{tag}".strip() if existing else tag


def _group_lines_by_pr_group_key(payload: dict, lines: list[dict]) -> dict[str, list[dict]]:
    default_key = _cstr(
        payload.get("wms_batch_id")
        or payload.get("batch_ref")
        or payload.get("batch_id")
    )
    grouped: dict[str, list[dict]] = {}
    for raw in lines:
        if not isinstance(raw, dict):
            continue
        item_code = _cstr(raw.get("item_code") or raw.get("itemCode"))
        qty = _as_flt(raw.get("received_qty") or raw.get("receivedQty") or raw.get("qty"))
        if not item_code or qty <= 0:
            continue
        carton_id = _cstr(raw.get("carton_id") or raw.get("cartonId") or raw.get("carton"))
        group_key = _cstr(raw.get("pr_group_key") or raw.get("prGroupKey")) or default_key
        if not group_key:
            frappe.throw(_("pr_group_key or wms_batch_id is required on grouped PR lines"))
        grouped.setdefault(group_key, []).append(
            {
                "item_code": item_code,
                "qty": qty,
                "carton_id": carton_id,
                "rate": _as_flt(raw.get("rate") or raw.get("unit_cost")),
            }
        )
    return grouped


def _create_or_return_grouped_pr(
    *,
    asn_no: str,
    supplier: str,
    warehouse: str,
    pr_group_key: str,
    lines: list[dict],
    make_pr: int,
    title: str | None = None,
    submit_pr: int = 1,
) -> tuple[frappe.model.document.Document, bool, list[dict]]:
    """
    Returns (pr_doc, created_new, missing_lines).
    Does not merge into unrelated ASN-linked PRs — only PR tagged WMS-BATCH:<key>.
    """
    tag = _batch_tag(pr_group_key)
    existing_name = _find_purchase_receipt_for_batch_tag(tag)
    missing: list[dict] = []

    if existing_name:
        pr = frappe.get_doc("Purchase Receipt", existing_name)
        if int(pr.docstatus or 0) == 1:
            for line in lines:
                if not _pr_has_line(pr, line["item_code"], line.get("carton_id") or "", line["qty"]):
                    missing.append(line)
            return pr, False, missing
        created_new = False
    else:
        pr = frappe.new_doc("Purchase Receipt")
        pr.flags.ignore_permissions = True
        pr.supplier = supplier
        pr.posting_date = getdate(now_datetime())
        _set_if_exists(pr, "set_warehouse", warehouse)
        if _has_field("Purchase Receipt", "title"):
            pr.title = _default_grouped_pr_title(
                supplier=supplier,
                asn_no=asn_no,
                pr_group_key=pr_group_key,
                explicit_title=title,
            )

        _apply_shipment_from_asn_to_pr_header(pr, asn_no)

        purchase_order = frappe.db.get_value(ASN_DOCTYPE, asn_no, "purchase_order")
        if purchase_order:
            _set_if_exists(pr, "purchase_order", purchase_order)

        _tag_pr_for_wms_batch(pr, tag)
        _tag_pr_for_wms_asn(pr, asn_no)
        created_new = True

    from printechs_wms.utils.wms_document_links import link_purchase_receipt_to_wms_asn

    _tag_pr_for_wms_asn(pr, asn_no)
    link_purchase_receipt_to_wms_asn(pr, asn_no)

    item_shipment = _shipment_value_for_pr_item(asn_no)
    for line in lines:
        item_code = line["item_code"]
        qty = line["qty"]
        carton_id = line.get("carton_id") or ""
        rate = line.get("rate") or 0
        if not rate:
            rate = _rate_for_asn_line(asn_no, item_code, carton_id)

        if not created_new and _pr_has_line(pr, item_code, carton_id, qty):
            continue

        item_row = {
            "item_code": item_code,
            "qty": qty,
            "warehouse": warehouse,
            "rate": rate,
        }
        if item_shipment:
            item_row["shipment_no"] = item_shipment
        _set_carton_on_pr_item(item_row, carton_id)
        pr.append("items", item_row)

    if not created_new:
        _apply_shipment_from_asn_to_pr_header(pr, asn_no)

    try:
        pr.set_missing_values()
    except Exception:
        pass

    pr.flags.ignore_mandatory = True
    saved_existing = False
    if created_new:
        pr.insert()
    elif pr.is_dirty():
        pr.save()
        saved_existing = True

    link_purchase_receipt_to_wms_asn(pr, asn_no)

    # Commit draft before submit so a submit validation error still leaves a retrievable PR name for WMS.
    if created_new or saved_existing:
        frappe.db.commit()

    submit_error = None
    should_submit = bool(make_pr) and bool(submit_pr)
    if should_submit and int(pr.docstatus or 0) == 0:
        try:
            pr.flags.ignore_mandatory = True
            pr.submit()
        except Exception as exc:
            submit_error = _cstr(exc)
            frappe.log_error(
                title=f"WMS grouped PR submit failed ({pr.name})",
                message=frappe.get_traceback(),
            )
            frappe.db.commit()

    pr.reload()

    for line in lines:
        if not _pr_has_line(pr, line["item_code"], line.get("carton_id") or "", line["qty"]):
            missing.append(line)

    if submit_error:
        pr.flags.wms_submit_error = submit_error  # type: ignore[attr-defined]

    return pr, created_new, missing


def _receive_asn_grouped_batch(payload: dict) -> dict:
    asn_no = _cstr(payload.get("asn_no") or payload.get("asn_name"))
    warehouse = _cstr(payload.get("warehouse"))
    make_pr = _as_int(payload.get("make_pr", 1), 1)
    update_asn = _as_int(payload.get("update_asn", 0), 0)
    title = _cstr(payload.get("title")) or None
    submit_pr = _as_int(
        payload.get("submit")
        if payload.get("submit") is not None
        else payload.get("submit_pr", 1),
        1,
    )

    if not asn_no:
        frappe.throw(_("asn_no is required"))
    if not warehouse:
        frappe.throw(_("warehouse is required"))
    if not frappe.db.exists(ASN_DOCTYPE, asn_no):
        frappe.throw(_("ASN not found"))

    supplier = frappe.db.get_value(ASN_DOCTYPE, asn_no, "supplier")
    if not supplier:
        frappe.throw(_("Supplier missing in ASN"))

    if not make_pr:
        return {"ok": True, "make_pr": 0, "version": API_VERSION, "mode": "grouped"}

    raw_lines = _parse_pr_lines(payload)
    if not raw_lines:
        frappe.throw(_("lines must be a non-empty list for grouped mode"))

    groups = _group_lines_by_pr_group_key(payload, raw_lines)
    if not groups:
        frappe.throw(_("No valid lines with item_code and qty"))

    purchase_receipts: list[str] = []
    group_results = []
    all_missing: list[dict] = []

    for pr_group_key, group_lines in groups.items():
        lock_name = None
        try:
            lock_name = _acquire_batch_lock(pr_group_key)
            pr, created_new, missing = _create_or_return_grouped_pr(
                asn_no=asn_no,
                supplier=supplier,
                warehouse=warehouse,
                pr_group_key=pr_group_key,
                lines=group_lines,
                make_pr=make_pr,
                title=title,
                submit_pr=submit_pr,
            )
            purchase_receipts.append(pr.name)
            submit_error = getattr(getattr(pr, "flags", None), "wms_submit_error", None)
            group_results.append(
                {
                    "pr_group_key": pr_group_key,
                    "purchase_receipt": pr.name,
                    "purchase_receipt_no": pr.name,
                    "created_new": created_new,
                    "docstatus": pr.docstatus,
                    "submitted": int(pr.docstatus or 0) == 1,
                    "submit_error": submit_error,
                    "pr_lines": len(pr.items or []),
                    "missing_lines": missing,
                }
            )
            all_missing.extend(missing)
        finally:
            _release_batch_lock(lock_name)

    primary = purchase_receipts[0] if purchase_receipts else None

    if update_asn and primary and _has_field(ASN_DOCTYPE, "purchase_receipt"):
        frappe.db.set_value(ASN_DOCTYPE, asn_no, "purchase_receipt", primary, update_modified=True)

    hardening_msg = None
    if all_missing:
        hardening_msg = _("Purchase Receipt saved but some requested lines were not found on the PR")

    submit_errors = [g.get("submit_error") for g in group_results if g.get("submit_error")]
    # WMS/mobile treat ok=false as total failure and drop purchase_receipt — keep ok true when a PR name exists.
    ok = bool(primary)
    warning_parts = []
    if hardening_msg:
        warning_parts.append(hardening_msg)
    if submit_errors:
        warning_parts.append(
            _("Purchase Receipt {0} saved as Draft; submit failed: {1}").format(
                primary, submit_errors[0]
            )
        )

    message = {
        "ok": ok,
        "purchase_receipt": primary,
        "purchase_receipt_no": primary,
        "purchase_receipt_name": primary,
        "purchase_receipts": purchase_receipts,
        "mode": "grouped",
        "submitted": bool(primary and group_results and group_results[0].get("submitted")),
        "warning": " | ".join(warning_parts) if warning_parts else None,
    }

    return {
        "ok": ok,
        "version": API_VERSION,
        "asn_no": asn_no,
        "warehouse": warehouse,
        "mode": "grouped",
        "purchase_receipt": primary,
        "purchase_receipt_no": primary,
        "purchase_receipt_name": primary,
        "purchase_receipts": purchase_receipts,
        "submitted": message.get("submitted"),
        "groups": group_results,
        "message": message,
        "warning": message.get("warning"),
        "missing_lines": all_missing or None,
        "line_match_ok": not bool(all_missing),
    }


def _detect_received_field() -> str:
    """Auto detect received qty field"""
    meta = _get_meta_safe(ASN_ITEM_DOCTYPE)
    for f in ["received_qty", "recvd_qty", "qty_received", "received"]:
        if meta.has_field(f):
            return f
    frappe.throw(_("No received quantity field found in WMS ASN Item"))


def _detect_correct_parentfield(asn_no: str, received_field: str) -> str:
    """
    Detect which ASN table actually contains inbound items.
    Prevents duplicate reads when ASN has multiple tables.
    """
    rows = frappe.db.sql(
        f"""
        SELECT
            parentfield,
            COUNT(*) AS row_count,
            SUM(COALESCE(`{received_field}`,0)) AS total_received
        FROM `tab{ASN_ITEM_DOCTYPE}`
        WHERE parent=%s AND parenttype=%s
        GROUP BY parentfield
        """,
        (asn_no, ASN_DOCTYPE),
        as_dict=True,
    )

    if not rows:
        frappe.throw(_("ASN has no item rows"))

    rows.sort(
        key=lambda x: (
            float(x.get("total_received") or 0),
            int(x.get("row_count") or 0),
        ),
        reverse=True,
    )
    return rows[0]["parentfield"]


def _group_items(rows: list[dict], received_field: str, group_items: int, rate_precision: int = RATE_GROUP_PRECISION):
    """
    Merge duplicate item rows into PR lines.

    Fixes duplicate PR items caused by:
      - slight unit_cost float differences
      - grouping by (item_code, rate) with high precision
      - optional single-line-per-item mode with weighted avg rate
    """
    grouped: dict = {}

    for r in rows:
        qty = _as_flt(r.get(received_field))
        if qty <= 0:
            continue

        item_code = r.get("item_code")
        if not item_code:
            continue

        rate_raw = _as_flt(r.get("unit_cost"))
        rate_key = round(rate_raw, rate_precision)

        if group_items:
            if GROUP_BY_ITEM_ONLY:
                key = (item_code,)
            else:
                key = (item_code, rate_key)
        else:
            # keep rows separate (but still normalize rate so PR line rate is clean)
            key = (item_code, rate_key, r.get("idx"))

        if key not in grouped:
            grouped[key] = {
                "item_code": item_code,
                "qty": 0.0,
                "rate": rate_key,        # final rate for PR line (may be adjusted below)
                "_amt": 0.0,             # for weighted avg
            }

        grouped[key]["qty"] += qty
        grouped[key]["_amt"] += qty * rate_raw

    # If we group by item_code only, compute weighted average rate per item
    if group_items and GROUP_BY_ITEM_ONLY:
        for k, g in grouped.items():
            qty = _as_flt(g.get("qty"))
            if qty > 0:
                avg = g["_amt"] / qty
                g["rate"] = round(avg, rate_precision)

    # drop internal
    for g in grouped.values():
        g.pop("_amt", None)

    return grouped


def _acquire_asn_lock(asn_no: str):
    """
    Prevent double PR creation when two devices call API simultaneously.
    Uses MySQL GET_LOCK. Works only if DB is MariaDB/MySQL.
    """
    lock_name = f"asn_pr_lock::{asn_no}"
    try:
        # wait up to 10 seconds
        got = frappe.db.sql("SELECT GET_LOCK(%s, %s) AS got", (lock_name, 10), as_dict=True)
        if got and int(got[0].get("got") or 0) == 1:
            return lock_name
    except Exception:
        # If DB doesn't support locks, just skip
        return None

    frappe.throw(_("Could not acquire lock for ASN {0}. Please retry.").format(asn_no))


def _release_asn_lock(lock_name: str | None):
    if not lock_name:
        return
    try:
        frappe.db.sql("SELECT RELEASE_LOCK(%s)", (lock_name,))
    except Exception:
        pass



def _resolve_shipment_no_from_asn(asn_no: str) -> str | None:
    """
    Shipment id for Purchase Receipt header/lines from WMS ASN.

    Primary: ``shipment_number`` on the ASN (business Shipment Number).
    Fallback: legacy fields only when they match an existing Shipment Master row.
    """
    asn = frappe.db.get_value(
        ASN_DOCTYPE,
        asn_no,
        ["shipment_number", "purchase_order", "airway_bill", "wms_ref", "name"],
        as_dict=True,
    ) or {}

    ship = _cstr(asn.get("shipment_number"))
    if ship:
        return ship

    for candidate in (asn.get("airway_bill"), asn.get("wms_ref"), asn.get("name")):
        shipment_no = _cstr(candidate)
        if shipment_no and frappe.db.exists("Shipment Master", shipment_no):
            return shipment_no

    po = _cstr(asn.get("purchase_order"))
    if po:
        return po

    return None


def _asn_link_fields_on_purchase_receipt() -> list[str]:
    fields: list[str] = []
    for candidate in (
        "custom_wms_asn",
        "advance_shipping_notice",
        "custom_advance_shipping_notice",
        "asn_no",
        "custom_asn_no",
        "custom_asn",
        "shipment",
    ):
        if _has_field("Purchase Receipt", candidate):
            fields.append(candidate)
    return fields


def _purchase_receipt_names_for_asn(
    asn_no: str, include_draft: bool, include_cancelled: bool
) -> list[str]:
    asn_no = _cstr(asn_no)
    if not asn_no:
        return []

    docstatus: list[int] = []
    if include_draft:
        docstatus.append(0)
    docstatus.append(1)
    if include_cancelled:
        docstatus.append(2)
    if not docstatus:
        docstatus = [0, 1]

    names: set[str] = set()
    for field in _asn_link_fields_on_purchase_receipt():
        for row in frappe.get_all(
            "Purchase Receipt",
            filters={field: asn_no, "docstatus": ["in", docstatus]},
            fields=["name"],
            limit_page_length=500,
        ):
            names.add(row.name)

    asn_tag = f"{WMS_ASN_TAG_PREFIX}{asn_no}"
    for row in frappe.get_all(
        "Purchase Receipt",
        filters={"remarks": ["like", f"%{asn_tag}%"], "docstatus": ["in", docstatus]},
        fields=["name"],
        limit_page_length=500,
    ):
        names.add(row.name)

    batch_prefix = WMS_BATCH_TAG_PREFIX
    for row in frappe.get_all(
        "Purchase Receipt",
        filters={"remarks": ["like", f"%{batch_prefix}%"], "docstatus": ["in", docstatus]},
        fields=["name", "remarks"],
        limit_page_length=500,
    ):
        if asn_tag in _cstr(row.get("remarks")):
            names.add(row.name)

    return sorted(names)


@frappe.whitelist()
def get_purchase_receipts_for_asn(asn_no=None, include_draft=1, include_cancelled=0):
    """
    WMS / Desktop: list Purchase Receipts for an ASN (grouped batches, partial receives).

    Returns a list of { name, title, docstatus, posting_date, status, remarks }.
    """
    asn_no = _cstr(asn_no or frappe.form_dict.get("asn_no"))
    if not asn_no:
        frappe.throw(_("asn_no is required"))

    include_draft = _as_int(include_draft, 1)
    include_cancelled = _as_int(include_cancelled, 0)
    pr_names = _purchase_receipt_names_for_asn(asn_no, bool(include_draft), bool(include_cancelled))

    rows = []
    for name in pr_names:
        data = frappe.db.get_value(
            "Purchase Receipt",
            name,
            ["name", "title", "docstatus", "posting_date", "status", "remarks"],
            as_dict=True,
        )
        if not data:
            continue
        rows.append(
            {
                "name": data.name,
                "purchase_receipt": data.name,
                "purchase_receipt_no": data.name,
                "title": data.title,
                "docstatus": data.docstatus,
                "posting_date": str(data.posting_date) if data.posting_date else None,
                "status": data.status,
                "remarks": data.remarks,
                "submitted": int(data.docstatus or 0) == 1,
            }
        )

    rows.sort(key=lambda r: (r.get("posting_date") or "", r.get("name") or ""), reverse=True)
    return rows


# ============================================================
# STATUS CHECK API
# ============================================================

@frappe.whitelist()
def get_pr_status_for_asn(asn_no=None):
    asn_no = asn_no or frappe.form_dict.get("asn_no")
    if not asn_no:
        frappe.throw(_("asn_no is required"))

    if not frappe.db.exists(ASN_DOCTYPE, asn_no):
        return {"ok": False, "reason": "ASN not found"}

    pr_no = frappe.db.get_value(ASN_DOCTYPE, asn_no, "purchase_receipt")
    if not pr_no:
        found = _purchase_receipt_names_for_asn(asn_no, include_draft=True, include_cancelled=False)
        pr_no = found[-1] if found else None

    if not pr_no:
        return {
            "ok": True,
            "purchase_receipt_created": False,
            "purchase_receipt_submitted": False,
        }

    if not frappe.db.exists("Purchase Receipt", pr_no):
        return {"ok": True, "warning": "PR linked but missing"}

    docstatus = frappe.db.get_value("Purchase Receipt", pr_no, "docstatus")

    return {
        "ok": True,
        "purchase_receipt": pr_no,
        "docstatus": docstatus,
        "submitted": docstatus == 1,
    }


# ============================================================
# MAIN API
# ============================================================

@frappe.whitelist(methods=["POST"])
def receive_asn_and_create_purchase_receipt(
    asn_no=None,
    warehouse=None,
    make_pr=1,
    group_items=1,
    rate_precision=None,
):
    """
    Creates Purchase Receipt from WMS ASN received quantities.

    **Grouped batch (WMS Complete Batch confirm):**
      Send ``mode: grouped`` or ``pr_group_policy: batch`` with ``lines`` and
      ``pr_group_key`` / ``wms_batch_id``. Creates one PR per group tagged
      ``WMS-BATCH:<batch_id>`` — never merges into an unrelated ASN-linked PR.

    **Legacy full-ASN:** reads all received qty on WMS ASN (no payload lines).

    Key improvements:
      1) Prevent duplicate PR lines caused by float unit_cost differences
      2) Optional: group by item_code only (weighted avg rate)
      3) MySQL GET_LOCK for race-safe creation
    """
    payload = _get_payload()

    if _is_grouped_batch_mode(payload):
        return _receive_asn_grouped_batch(payload)

    asn_no = asn_no or payload.get("asn_no")
    warehouse = warehouse or payload.get("warehouse")
    make_pr = _as_int(payload.get("make_pr", make_pr) or 1, 1)
    group_items = _as_int(payload.get("group_items", group_items) or 1, 1)
    mode = _cstr(payload.get("mode")).lower()

    # allow per-call override
    rate_precision = _as_int(payload.get("rate_precision", rate_precision or RATE_GROUP_PRECISION), RATE_GROUP_PRECISION)

    if not asn_no:
        frappe.throw(_("asn_no is required"))

    if not warehouse:
        frappe.throw(_("warehouse is required"))

    if not frappe.db.exists(ASN_DOCTYPE, asn_no):
        frappe.throw(_("ASN not found"))

    supplier = frappe.db.get_value(ASN_DOCTYPE, asn_no, "supplier")
    if not supplier:
        frappe.throw(_("Supplier missing in ASN"))

    if not make_pr:
        return {"ok": True, "make_pr": 0, "version": API_VERSION}

    if mode == "increment":
        frappe.throw(
            _(
                "mode increment is deprecated for WMS inbound — use mode grouped with pr_group_key "
                "(one Purchase Receipt per receiving batch). See WMS-BATCH tags."
            )
        )

    lock_name = None
    try:
        # --------------------------------------------------------
        # LOCK (prevents race condition duplicates)
        # --------------------------------------------------------
        lock_name = _acquire_asn_lock(asn_no)

        # --------------------------------------------------------
        # IDEMPOTENCY CHECK (inside lock) — full-ASN only
        # --------------------------------------------------------
        existing_pr = frappe.db.get_value(ASN_DOCTYPE, asn_no, "purchase_receipt")
        if existing_pr and frappe.db.exists("Purchase Receipt", existing_pr):
            return {"ok": True, "already_exists": 1, "purchase_receipt": existing_pr, "version": API_VERSION}

        # --------------------------------------------------------
        # DETECT FIELDS
        # --------------------------------------------------------
        received_field = _detect_received_field()
        parentfield = _detect_correct_parentfield(asn_no, received_field)

        fields = ["item_code", received_field, "idx", "parentfield"]
        if _has_field(ASN_ITEM_DOCTYPE, "unit_cost"):
            fields.append("unit_cost")

        # --------------------------------------------------------
        # LOAD ASN ITEMS (FILTERED)
        # --------------------------------------------------------
        rows = frappe.get_all(
            ASN_ITEM_DOCTYPE,
            filters={
                "parent": asn_no,
                "parenttype": ASN_DOCTYPE,
                "parentfield": parentfield,
            },
            fields=fields,
            order_by="idx asc",
        )

        grouped = _group_items(rows, received_field, group_items, rate_precision=rate_precision)
        if not grouped:
            frappe.throw(_("No received quantity found"))

        # --------------------------------------------------------
        # CREATE PURCHASE RECEIPT
        # --------------------------------------------------------
        pr = frappe.new_doc("Purchase Receipt")
        pr.flags.ignore_permissions = True

        pr.supplier = supplier
        pr.posting_date = getdate(now_datetime())

        # header set_warehouse (if field exists)
        _set_if_exists(pr, "set_warehouse", warehouse)

        _apply_shipment_from_asn_to_pr_header(pr, asn_no)

        purchase_order = frappe.db.get_value(ASN_DOCTYPE, asn_no, "purchase_order")
        if purchase_order:
            _set_if_exists(pr, "purchase_order", purchase_order)

        item_shipment = _shipment_value_for_pr_item(asn_no)
        for g in grouped.values():
            item_row = {
                "item_code": g["item_code"],
                "qty": g["qty"],
                "warehouse": warehouse,
                "rate": g["rate"],
            }
            if item_shipment:
                item_row["shipment_no"] = item_shipment
            pr.append("items", item_row)

        # Optional defaults/validation
        try:
            pr.set_missing_values()
        except Exception:
            pass

        # insert draft (shipment_no from ASN shipment_number when PR custom fields exist)
        pr.flags.ignore_mandatory = True
        pr.insert()

        from printechs_wms.utils.wms_document_links import link_purchase_receipt_to_wms_asn

        link_purchase_receipt_to_wms_asn(pr, asn_no, only_if_asn_pr_empty=False)

        return {
            "ok": True,
            "version": API_VERSION,
            "asn_no": asn_no,
            "purchase_receipt": pr.name,
            "supplier": supplier,
            "warehouse": warehouse,
            "set_warehouse_set": bool(_has_field("Purchase Receipt", "set_warehouse")),
            "picked_parentfield": parentfield,
            "source_rows": len(rows),
            "pr_lines": len(pr.items),
            "grouped": bool(group_items),
            "group_mode": ("item_only_weighted_avg" if (group_items and GROUP_BY_ITEM_ONLY) else "item_and_rate"),
            "rate_precision": rate_precision,
            "docstatus": pr.docstatus,
        }

    finally:
        _release_asn_lock(lock_name)
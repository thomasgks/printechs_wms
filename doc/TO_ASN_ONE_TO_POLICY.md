# Transfer Order ↔ ASN — locked policy (2026-11-01)

**Status:** Approved by business. ERP / desktop / Excel behaviour should match this document.

---

## 1. Naming (aligned with ASN)

| Field | Rule |
|-------|------|
| **TO Title** (`to_title`) | When ASN is linked → **always same as Shipment Number** (e.g. `ASN-01112026`). |
| **TO-EXT-… / ad-hoc titles** | **Retired** for new work. Do not use in Excel, desktop, or manual entry. |
| **ERP document name** | **`WMS-TO-.#####`** naming series (default). Optional future **`WMS-TO-EXT-.#####`** only if product asks for parity with `WMS-ASN-EXT-.#####`; display id remains **Shipment Number** via `to_title`. |
| **Excel item `parent`** | Must match **`to_title`** (= shipment number when ASN linked). |
| **Excel `asn`** | WMS ASN **name** or **shipment_number** (import resolves to link). |

If **no ASN** link (exception only): `to_title` may use **`MMDDYY-NNNN`** auto sequence (same pattern as ASN fallback).

---

## 2. One TO per ASN

| Rule | Detail |
|------|--------|
| **1:1** | At most **one** non-cancelled **WMS Transfer Order** per **WMS ASN** (shipment). |
| **Re-import / Excel** | Same **`asn`** → **update** existing TO lines and header — **never** create a second TO. |
| **ERP manual** | Second TO with same **`asn`** is **blocked** (validation on save/submit). |
| **Desktop / WMS app** | Must **not** create a second logical TO for the same shipment. If ERP already has Draft or Submitted TO for that ASN → **open that TO**; show message e.g. *“Shipment ASN-01112026 already has TO WMS-TO-00005.”* |
| **Source of truth after ERP import** | **Pull from ERP**; local ids must map to ERP **`name`** + display **`to_title`** (shipment number). |

---

## 3. Submit order (ASN before TO)

| Step | Requirement |
|------|-------------|
| **ASN** | Must be **Submitted** (`docstatus = 1`) before **TO Submit**. |
| **TO Draft** | May exist while ASN is still Draft **only if** business allows planning in ERP; **TO Submit** must still fail until ASN is Submitted. |
| **User message** | On TO submit when ASN not submitted: *“Shipment must be submitted before this Transfer Order can be submitted.”* (existing ERP validation.) |

**Policy (approved):** System **restricts TO submit** until ASN is submitted; user is prompted to submit ASN first.

---

## 4. Recommended workflow

```text
1. Import / create ASN → set Shipment Number → Submit ASN when firm.
2. Import TO Excel OR one Draft TO:
      asn = shipment link
      to_title = Shipment Number (or blank → auto from ASN)
      Re-import same shipment → updates same TO only.
3. Submit TO only after ASN is Submitted.
4. Desktop: Pull from ERP — one TO row per shipment; no parallel TO-EXT local records.
```

---

## 5. Implementation checklist

- [x] TO Excel import: resolve **`asn`**; **`to_title`** = shipment number when linked; **update by `asn`** first.
- [x] **`transfer_order_validation`**: one TO per ASN; TO submit only if ASN submitted.
- [x] **Created On** / **Last Modified** on WMS ASN and WMS Transfer Order (list + form).
- [ ] Desktop/middleware: block new TO for ASN that already has ERP TO (pending desktop release).
- [ ] Planner SOP: no second **Add WMS Transfer Order** for same shipment — use **Import TO** or edit existing.

---

## 6. Related docs

- [SHIPMENT_TRANSFER_ORDER_ERP.md](./SHIPMENT_TRANSFER_ORDER_ERP.md) — matrix, validation, Excel columns.
- [CURSOR_WMS_CLIENT_INTEGRATION.md](./CURSOR_WMS_CLIENT_INTEGRATION.md) — Pull TO (`get_tos_for_wms`, submitted-only for ops sync).

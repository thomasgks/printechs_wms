# Warehouse → store transfer (Option 1 — MR-native)

**Decision:** Implement **Option 1** now. **Option 2** (WMS Transfer Order for store replenishment without ASN) is **deferred**.

**Out of scope:** WMS Transfer Order for store replenishment, ASN, Purchase Receipt.

**Sync policy:** Only **submitted** MRs sync to desktop/mobile by default; completed/transferred hidden unless filter — see `doc/WMS_DESKTOP_MOBILE_SYNC_POLICY.md`.

---

## Finalized posting & submit (updated)

| Topic | Decision |
|-------|----------|
| Posting model | **One Stock Entry per MR dispatch session** (one store). User scans **many cartons** into that session; lines **append to the same Draft SE**. |
| Submit | User taps **Generate / Complete transfer** once → **submit that SE** (pilot: auto-submit on complete). |
| Idempotency | **`external_ref` = dispatch session** (e.g. `MR-DSP:{mr_no}:{session_uuid}`), not one ref per carton. Carton id on **each SE line** for traceability. |
| Partial MR over time | Multiple **completed dispatch sessions** → **multiple submitted SEs** on the same MR (ERP partial transfer). |

**Not used:** one SE per carton; ASN-style batch PR posting.

### Why not write scans to MR `picked_qty`?

| MR item field (your screenshot) | ERP meaning | Use for WMS scans? |
|---------------------------------|-------------|-------------------|
| **Quantity / Stock Qty** | Requested | Demand only |
| **Completed Qty** (`ordered_qty`) | Read-only; sum from **submitted** Stock Entries | Shows **transferred**, not in-progress picks |
| **Received Qty** | Receipt side (other flows) | Not warehouse dispatch |
| **Picked Qty** (`picked_qty`) | Hidden, read-only; updated from **Pick List** | Poor fit unless you adopt Pick List; WMS would fight ERP |

**Recommended:** accumulate scans in **Draft Stock Entry** (+ WMS ledger rules below) or a **WMS MR Dispatch Session** doc that builds the SE on complete. Management sees **Draft SE** in ERP (or session status in WMS) until submit.

### Dispatch session APIs (implemented)

| Method | Path |
|--------|------|
| Start | `printechs_wms.api.mr_dispatch_session.start_mr_dispatch_session` |
| Append carton | `printechs_wms.api.mr_dispatch_session.append_mr_dispatch_carton` |
| Complete / submit | `printechs_wms.api.mr_dispatch_session.complete_mr_dispatch_session` |
| MR SE list | `printechs_wms.api.material_request.get_stock_entries_for_material_request` |

Client integration: `doc/CURSOR_WMS_CLIENT_INTEGRATION.md`.

Legacy `create_stock_entry_from_transfer_carton` remains for desktop single-shot (requires `transfer_carton_id` when MR set).

### Stock Entry fields (ERP form)

| Field | WMS behaviour |
|-------|----------------|
| **Material Request** (`custom_material_request`) | Set from dispatch payload |
| **Pick List** | Set **only if** a submitted Pick List exists for that MR in ERP (or `pick_list` in payload). WMS scan flow does **not** create Pick List — empty is normal when you dispatch straight from MR. |
| **Add to Transit** | Always set |
| **Source / Target warehouse** | Main warehouse → **Goods In Transit** (auto-resolved if `to_warehouse` omitted) |
| **Receiving warehouse** | Store (`custom_receiving_warehouse`) |
| **Stock Entry (Outward GIT)** | Empty on **outward** in-transit SE; populated on **receipt** SE at store |

Backfill links on an existing SE: `printechs_wms.api.stock_entry_mr_transfer.backfill_stock_entry_mr_transfer_links`.

---

## Business rules

| Rule | Detail |
|------|--------|
| Demand | **One Material Request per store** (Material Transfer, main warehouse → store). |
| Floor | Multi-select MRs; scan into **destination cartons** (ASN-like UX). |
| Carton | One **destination transfer carton** = one store = one MR. |
| Partial MR | Multiple **submitted SEs** per MR (multiple dispatch sessions / waves); each session can hold **many cartons**. |
| Store receive | Transfer in per **in-transit Stock Entry**. |

---

## Carton & location (mandatory)

**No pick, pack, or ERP post without valid WMS location and carton data.**

### Source (every item line on dispatch)

| Field | Required | Notes |
|-------|----------|--------|
| **Bin location** | Yes | Must resolve to **WMS Bin Location** in the **from warehouse** (e.g. `bin_location`, `source_location`). |
| **Source carton** | Yes | Carton ID stock is taken from (e.g. `source_carton`, `carton_id`). |

Enforced today by `validate_transfer_out_items()` in `wms_stock_movement.py` (auto warehouse pick disabled).

### Destination (carton dispatch)

| Field | Required | Notes |
|-------|----------|--------|
| **`transfer_carton_id`** | Yes | Destination/shipment carton id **per scan / line** (which carton goods were packed into). Session-level `dispatch_ref` identifies the SE. |
| **Destination staging location** | TBD pilot | If warehouse scans a **dock/staging bin** for packed cartons, require `destination_location` on session close; mobile to confirm during pilot. |

### Central WMS API (middleware)

- Reject scans without **source location + source carton**.
- Reject **complete carton → ERP** without **`transfer_carton_id`** and at least one valid line.
- Optional: reject if **WMS Stock Balance** insufficient at location/carton before calling ERP.

### ERP API hardening (Option 1 build)

- `create_stock_entry_from_transfer_carton`: throw if `transfer_carton_id` missing.
- Keep `validate_transfer_out_items(items, require_carton=True)` before insert.
- Extend validation: **`resolve_bin_location` must exist** in `WMS Bin Location` for from warehouse (fail fast with clear message).

---

## Material Request status — ERP vs WMS

ERPNext **owns MR status** for Material Transfer. WMS **does not write** MR `status` manually; it updates when **submitted** Stock Entries linked to MR lines are posted.

### ERP statuses (Material Transfer, submitted MR)

| ERP `status` | Meaning (`per_ordered` = % of MR qty on submitted transfer SEs) |
|--------------|------------------------------------------------------------------|
| **Pending** | Submitted MR, nothing transferred yet (`per_ordered = 0`). |
| **Partially Received** | ERP label for Material Transfer when `0 < per_ordered < 100` (partial transfer). |
| **Transferred** | Fully transferred (`per_ordered = 100`). |

Also: **Draft** (not submitted), **Stopped**, **Cancelled**.

> UI may show **“Partially Transferred”** instead of ERP’s **“Partially Received”** for Material Transfer — display mapping only, not a second ERP status.

### What happens on each carton → SE (auto-submit)

1. WMS calls `create_stock_entry_from_transfer_carton` with MR + lines + location/carton.
2. WMS ledger transfer-out runs (`apply_transfer_out`).
3. SE **submits** → ERP sums `transfer_qty` on **Stock Entry Detail** → MR Item **`ordered_qty`** → MR **`per_ordered`** → **`status`** recalculated.

**WMS module responsibility:**

| Layer | Role |
|-------|------|
| **ERP** | Source of truth for **Pending / Partially Received / Transferred**. |
| **WMS API pull** | Expose `status`, `per_ordered`, per-line `qty`, `ordered_qty`, **`pending_qty`** (`qty - ordered_qty`) for mobile/desktop. |
| **Central WMS session (optional)** | Operational **“In progress”** when user has open cartons/scans **not yet pushed** to SE — **middleware only**, not stored on MR. |
| **Display mapping (mobile)** | e.g. Session active + `per_ordered=0` → “In progress”; ERP Partially Received → “Partially transferred”; Transferred → “Completed”. |

No custom MR status field required for Option 1 unless the business wants a explicit **“Picking started”** before first SE — then use WMS session flag only.

---

## Flow

```text
Brand Manager: MR per store (submit MR in ERP when ready for warehouse)
       ↓
Mobile: multi-select MRs → scan source location + source carton → pack destination carton
       ↓
Scan cartons → append to Draft SE → Complete → submit one SE (auto-submit on complete for pilot)
       ↓
ERP MR status / per_ordered updates automatically
       ↓
Store: transfer in per in-transit SE
```

---

## Existing ERP APIs (reuse)

| API | Role |
|-----|------|
| `material_request.get_material_transfer_requests` | MR list (+ v2 pending qty). |
| `desktop_stock_entry.create_stock_entry_from_transfer_carton` | Legacy single-shot; mobile uses **dispatch session** APIs. |
| `stock_entry_material_request.*` | MR on SE. |
| `intransit_transfer.*` | Receipt at store. |

MR path: omit `transfer_order`, `asn_no`.

---

## Gaps to implement (Option 1)

### ERPNext

1. MR pull **v2** — `ordered_qty`, `pending_qty`, `per_ordered`, ERP `status` (+ friendly label).
2. `get_stock_entries_for_material_request`.
3. Hard require **`transfer_carton_id`** + validate bin location exists.
4. Pending qty check vs carton lines before submit.

### Middleware + mobile

1. MR session; carton bound to one MR.
2. **Complete carton** → single ERP post (no batch).
3. Enforce location/carton on every scan; block ERP call otherwise.

### Desktop

1. MR progress from ERP fields + list of SEs per MR.

---

## Deferred — Option 2

WMS Transfer Order for store replenishment (no ASN), later.

---

## Related

- `doc/ASN_PARTIAL_RECEIPT_API.md` — batch PR pattern; **not** used for MR store transfer posting.

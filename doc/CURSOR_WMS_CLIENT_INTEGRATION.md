# Cursor AI — WMS Desktop, Mobile & Middleware integration

Use this document as the **prompt/script** when updating **Printechs WMS Desktop**, **Mobile**, and **central WMS API** after ERP backend changes in `printechs_wms`.

**ERP base URL example:** `https://<site>/api/method/`  
**Auth:** Frappe token or session as you use today.

---

## 1. Sync pull (Desktop + Middleware → ERP)

### Material Request (store transfer)

```
GET/POST printechs_wms.api.material_request.get_material_transfer_requests
```

| Param | Value |
|-------|--------|
| `from_warehouse` | Main warehouse name |
| `docstatus` | **1** (only submitted; do not pass 0) |
| `exclude_completed` | **1** (default) |
| `include_completed` | **0** unless “Show completed” UI |
| `exclude_completed_lines` | **1** optional — hide MR lines with pending_qty=0 |
| `modified_after` | Delta sync timestamp |
| `include_items` | **1** |

**Response fields to store locally:** `material_request_no`, `status`, `status_display`, `per_ordered`, `total_pending_qty`, `items[]` with `material_request_item`, `pending_qty`, `target_warehouse_code`.

### WMS ASN

Use **either** (align both in middleware):

```
printechs_wms.api.wms_sync.get_asns_for_wms
printechs_wms.api.pull_sync.get_asns_for_wms
```

| Param | Value |
|-------|--------|
| `docstatus` | Forced **1** on server |
| `exclude_completed` | **1** |
| `include_completed` | **0** unless history view |
| `modified_after` | Delta sync |

### WMS Transfer Order (ASN distribution)

```
printechs_wms.api.wms_sync.get_tos_for_wms
```

| Param | Value |
|-------|--------|
| `exclude_completed` | **1** |
| `include_completed` | **0** |

**Header fields for desktop (include in local DB):**

| ERP field | Desktop use |
|-----------|-------------|
| `name` | ERP primary key (`WMS-TO-…`) |
| `to_title` | Display id (= Shipment Number when linked) |
| `asn` | Link to ASN `name` |
| `creation` | System created timestamp |
| `modified` | Delta sync cursor |
| `wms_created_on` | **Created On** (same as `creation` after migrate; prefer for display) |
| `wms_modified_on` | Last modified display |

**ASN list/detail** (`get_asns_for_wms`, `pull_sync.get_asns_for_wms`, `get_asn_detail`): same pattern — `creation`, `modified`, `wms_created_on`, `wms_modified_on`, plus `shipment_number`.

**Rule:** Never sync Draft (`docstatus=0`) MR/ASN/TO to operational tables.

---

## 2. Store transfer — MR dispatch session (Mobile → Middleware → ERP)

**Flow:** multi-carton scans → **one Draft Stock Entry** → **Complete** submits SE.

### 2a. Start (optional)

```
POST printechs_wms.api.mr_dispatch_session.start_mr_dispatch_session
```

```json
{
  "material_request": "MAT-MR-2026-00001",
  "dispatch_ref": "optional-uuid-for-idempotency"
}
```

Returns: `dispatch_ref`, `items[]` with pending qty, existing `stock_entry_no` if session already started.

### 2b. Append each destination carton

```
POST printechs_wms.api.mr_dispatch_session.append_mr_dispatch_carton
```

```json
{
  "dispatch_ref": "MR-DSP:MAT-MR-2026-00001:abc123",
  "material_request": "MAT-MR-2026-00001",
  "transfer_carton_id": "DEST-CTN-001",
  "company": "MAATC",
  "from_warehouse_code": "028",
  "to_warehouse_code": "004",
  "custom_receiving_warehouse": "004 - Alras - Almoosa - MAATC",
  "items": [
    {
      "item_code": "108226",
      "qty": 2,
      "material_request_item": "<MR Item row name>",
      "bin_location": "L001-A-01",
      "source_carton": "CN-SOURCE-99",
      "carton_id": "CN-SOURCE-99"
    }
  ]
}
```

**Required every line:** `bin_location` (or alias), **source carton**, `qty` > 0.  
**Required header:** `transfer_carton_id` (destination carton).

Repeat for each carton; same `dispatch_ref`.

### 2c. Complete dispatch

```
POST printechs_wms.api.mr_dispatch_session.complete_mr_dispatch_session
```

```json
{
  "dispatch_ref": "MR-DSP:MAT-MR-2026-00001:abc123",
  "material_request": "MAT-MR-2026-00001",
  "submit": 1
}
```

### 2d. List SEs for an MR (Desktop monitor)

```
GET printechs_wms.api.material_request.get_stock_entries_for_material_request
  ?material_request=MAT-MR-2026-00001&include_draft=1
```

---

## 3. Mobile app changes (Cursor prompt)

Copy into Cursor for the **Mobile** repo:

```text
Integrate ERP MR store transfer (Option 1):

1. Sync: pull only submitted MRs via get_material_transfer_requests (docstatus=1, exclude_completed=1). Show status_display and pending_qty per line.

2. New module "Store Transfer (MR)" separate from ASN:
   - Multi-select MR list (one MR per store).
   - Start dispatch: call start_mr_dispatch_session OR generate dispatch_ref client-side and use first append.
   - For each destination carton: scan source location + source carton + items; call append_mr_dispatch_carton with transfer_carton_id.
   - Block UI if location or carton missing.
   - "Complete transfer" calls complete_mr_dispatch_session (submit=1).

3. Do not use WMS Transfer Order for this module.

4. Optional filter: hide completed MRs locally; refresh with include_completed=1 for history.

5. Transfer-in at store: unchanged — per in-transit Stock Entry.
```

---

## 4. Central WMS API / Middleware (Cursor prompt)

```text
Update Printechs WMS API middleware:

1. Scheduled ERP pull:
   - MR: get_material_transfer_requests (submitted, exclude_completed)
   - ASN: pull_sync.get_asns_for_wms OR wms_sync.get_asns_for_wms (same filters)
   - TO: get_tos_for_wms (exclude_completed)

2. Store transfer orchestration:
   - Persist dispatch_ref, material_request, transfer_carton_id per carton in local DB.
   - Proxy append_mr_dispatch_carton and complete_mr_dispatch_session to ERP.
   - Idempotency: reuse dispatch_ref on retry.

3. Do not expose Draft MR/ASN/TO to mobile operational endpoints.

4. Archive local copies when ERP status is Transferred / ASN Completed / TO Completed on next delta sync.
```

---

## 5. WMS Desktop (Cursor prompt)

```text
Update Printechs WMS Desktop ERP sync:

1. Replace MR pull if it used docstatus=0 — use docstatus=1, exclude_completed=1, modified_after delta.

2. ASN pull via pull_sync.get_asns_for_wms: now enforces docstatus=1 and excludes Completed/Cancelled by default.

3. TO pull via get_tos_for_wms with exclude_completed=1.

4. UI: default "Active only"; toggle "Show completed" sets include_completed=1 on refresh or filters local DB.

5. Optional screen: MR detail with get_stock_entries_for_material_request (include_draft=1) to show in-progress Draft SE.

6. Legacy single-carton POST create_stock_entry_from_transfer_carton still works for desktop-only pushes; MR path requires transfer_carton_id + bin validation.
```

---

## 6. ERP method reference (quick)

| Purpose | Method |
|---------|--------|
| MR list | `printechs_wms.api.material_request.get_material_transfer_requests` |
| MR SE list | `printechs_wms.api.material_request.get_stock_entries_for_material_request` |
| Dispatch start | `printechs_wms.api.mr_dispatch_session.start_mr_dispatch_session` |
| Dispatch append | `printechs_wms.api.mr_dispatch_session.append_mr_dispatch_carton` |
| Dispatch complete | `printechs_wms.api.mr_dispatch_session.complete_mr_dispatch_session` |
| ASN list | `printechs_wms.api.wms_sync.get_asns_for_wms` / `pull_sync.get_asns_for_wms` |
| TO list | `printechs_wms.api.wms_sync.get_tos_for_wms` |
| ASN partial PR | `printechs_wms.api.asn_partial_purchase_receipt.*` (see ASN_PARTIAL_RECEIPT_API.md) |
| Catalog zip (Desktop SOH) | `printechs_wms.api.catalog.generate_catalog_export` / `get_catalog_export_status` (see CATALOG_EXPORT_API.md) |
| ERP Pick List ↔ WMS | `doc/WMS_ERP_PICK_LIST_INTEGRATION.md`, `wms_pick_list.get_open_pick_lists_for_mr` |
| Grouped ASN → PR | `printechs_wms.api.asn_to_purchase_receipt.receive_asn_and_create_purchase_receipt` (see ASN_GROUPED_PURCHASE_RECEIPT.md) |
| Transfer → transit SE | `printechs_wms.api.intransit_transfer.create_material_transfer_add_to_transit` |
| Transfer carton SE | `printechs_wms.api.desktop_stock_entry.create_stock_entry_from_transfer_carton` |

---

## 6b. Purchase Receipt & Stock Entry — ERP fields & JSON (no core DocType JSON change)

ERPNext **standard** `Purchase Receipt` / `Stock Entry` JSON is unchanged. Printechs adds **Custom Fields** on the site (patch `ensure_wms_erp_connection_custom_fields`).

### ERP custom fields (read on pull / show in UI if you mirror ERP)

| DocType | Field | Type | Value |
|---------|--------|------|--------|
| Purchase Receipt | `custom_wms_asn` | Link | WMS ASN **name** (`WMS-ASN-EXT-…`) |
| Stock Entry | `custom_wms_asn` | Link | WMS ASN name |
| Stock Entry | `custom_wms_transfer_order` | Link | WMS Transfer Order **name** (`WMS-TO-…`) |
| Stock Entry | `custom_wms_purchase_receipt` | Link | Optional PR name |

(Site may also have `custom_shipment_no` / line `shipment_no` on PR — filled from **WMS ASN.shipment_number**; mobile does **not** send shipment on PR create.)

### API request JSON — **add / keep sending** (recommended)

| Flow | Endpoint | Fields for links |
|------|----------|------------------|
| ASN → PR (grouped / partial / full) | `receive_asn_and_create_purchase_receipt`, `create_partial_purchase_receipt_from_batch` | **`asn_no`** = WMS ASN **document name** (required). No shipment field. |
| Transfer out / carton → transit | `create_stock_entry_from_transfer_carton`, `create_material_transfer_add_to_transit` | **`asn_no`**, **`transfer_order`** (WMS-TO name) when known; optional **`purchase_receipt`** / **`purchase_receipt_no`** |
| Transfer-in receipt | `end_transit_create_receipt` | Unchanged; receipt SE **copies** links from in-transit SE |

**Aliases resolved on ERP:** `asn_name`; `wms_transfer_order`; TO lookup by **`to_title`** if `transfer_order` is a display id.

### API response JSON — **no breaking changes**

Existing keys unchanged (`purchase_receipt`, `stock_entry`, `stock_entry_no`, `docstatus`, `submitted`, etc.). ERP **does not** currently add `custom_wms_*` to those responses — links exist on the ERP document after create. Optional client work:

- Store **`asn_no`** / **`transfer_order`** you sent with the request next to local PR/SE ids.
- Or extend WMS API to **`frappe.client.get`** PR/SE with the custom fields after create.

### Local DB (Desktop / Mobile / middleware) — suggested columns

| Local entity | Store |
|--------------|--------|
| Purchase Receipt mirror | `erp_pr_name`, `erp_asn_name` (= `custom_wms_asn`) |
| Stock Entry mirror | `erp_se_name`, `erp_asn_name`, `erp_to_name`, optional `erp_pr_name` |
| ASN mirror | `erp_asn_name`, `shipment_number` (from pull); optional `erp_purchase_receipt` (one primary on ASN header) |

ASN/TO **pull** already includes `shipment_number`, `creation`, `wms_created_on`, etc. (see §1). No new pull fields required for PR/SE unless you add a dedicated ERP read.

Full ERP Connections behaviour: **`doc/WMS_ERP_CONNECTIONS.md`**.

---

## 7. Deploy ERP app

After pulling backend code:

```bash
cd /path/to/frappe-bench
bench --site <site> migrate
bench --site <site> clear-cache
bench restart
```

---

## 8. WMS → ERP tracking & HQ dashboard (push)

Management at HQ cannot reach the warehouse server. Extend the **same scheduled sync worker** (Desktop cron or WMS API) with:

1. `POST printechs_wms.api.wms_tracking_push.receive_tracking_batch` — carton start/complete rows  
2. `POST printechs_wms.api.wms_tracking_push.receive_dashboard_snapshot` — KPI JSON every 30–60s  

Full payload schemas, outbox pattern, Mobile responsibilities: **`doc/WMS_ERP_TRACKING_DASHBOARD_INTEGRATION.md`**.

---

## Related specs

- `doc/WMS_ERP_TRACKING_DASHBOARD_INTEGRATION.md`
- `doc/MR_STORE_TRANSFER_OPTION1.md`
- `doc/WMS_DESKTOP_MOBILE_SYNC_POLICY.md`
- `doc/ASN_PARTIAL_RECEIPT_API.md`
- `doc/WMS_ERP_CONNECTIONS.md` — ERP Connections tab (ASN ↔ PR ↔ TO ↔ Stock Entry); send `asn_no` / `transfer_order` on transfer SE payloads

# WMS → ERP tracking & management dashboard integration

**Audience:** Printechs-WMS-API, Mobile, Desktop scheduler developers.  
**ERP app:** `printechs_wms` on ERPNext (HQ reads dashboard here; warehouse has no inbound from HQ).

**Network rule:** Only **WMS server** connects **outbound** to ERP. Extend your existing **scheduled pull/push** jobs — do not add ERP calls from Mobile handsets.

---

## 1. Architecture

```text
Mobile  →  WMS API  →  MySQL (operational truth: waves, tasks, scans)

WMS scheduler (same as MR/ASN pull & PR/SE push):
  1. Pull from ERP     (existing)
  2. Post outbox       (existing: PR, SE, …)
  3. Push tracking     (NEW: carton activities)
  4. Push snapshot     (NEW: dashboard JSON)

ERPNext:
  WMS Carton Activity      ← row per carton handling (start/complete)
  WMS Dashboard Snapshot   ← one row per warehouse, KPI JSON
  WMS Integration Event Log ← optional milestone events
```

**Do not** replicate `wms_picking_task`, `wms_picking_wave`, etc. as ERP DocTypes. Compute wave/task **counts** in WMS SQL and send in the **snapshot** only.

---

## 2. ERP setup (once per site)

1. `bench migrate` (installs **WMS Carton Activity**, **WMS Dashboard Snapshot**).
2. Open **WMS Integration Settings**:
   - Set **Default Receiving Warehouse** (e.g. `WH-MAIN`).
   - Set **WMS Inbound API Key** (long random string).
   - **Dashboard Stale Warning (seconds)** — default `300`.
3. Create ERP **User** for integration (e.g. `wms.integration@company.com`) with API Key + Secret **or** use the inbound key only (see auth below).
4. HQ UI (Phase 2): call `get_management_dashboard` from a Workspace Page (not built in this pass).

---

## 3. Authentication (WMS → ERP)

Use **either** (recommended: both):

| Method | Use |
|--------|-----|
| Frappe **token** | `Authorization: token <api_key>:<api_secret>` on all POSTs |
| Shared secret | Header `X-WMS-Integration-Key: <same as WMS Inbound API Key in settings>` |

If **WMS Inbound API Key** is empty, ERP accepts push from any authenticated Frappe user (dev only).

**Base URL:** `https://<erp-site>/api/method/`

---

## 4. New ERP APIs (implement on WMS side)

### 4.1 Push carton activities (batch)

**Method:** `POST printechs_wms.api.wms_tracking_push.receive_tracking_batch`

**When to call:** Every 1–2 minutes **and** after draining a local **tracking outbox** (insert outbox row when Mobile/API completes **Open Carton** / **Complete Carton** / transfer carton complete).

**Headers:** `Content-Type: application/json`, auth as §3.

**Body:**

```json
{
  "warehouse": "WH-MAIN",
  "activities": [
    {
      "activity_key": "ASN:WH-MAIN:CRT-001:SESSION-abc",
      "event_id": "evt-uuid-1",
      "direction": "ASN_RECEIVE",
      "wms_carton_id": "CRT-001",
      "status": "Completed",
      "source_document_type": "ASN",
      "source_document_ref": "ASN-2026-00123",
      "wms_asn": "ASN-2026-00123",
      "picker_user_id": "picker01",
      "picker_name": "Ahmed",
      "device_id": "DEV-12",
      "session_id": "SESSION-abc",
      "started_at": "2026-10-05T14:01:00",
      "finished_at": "2026-10-05T14:18:00",
      "paused_seconds": 120,
      "active_seconds": 900,
      "verified_pieces": 48,
      "verified_lines": 12,
      "receiving_batch_ref": "BATCH-2026-10-05-01",
      "erp_reference_doctype": "Purchase Receipt",
      "erp_reference_name": "MAT-PR-2026-00456",
      "erp_posting_status": "Submitted"
    }
  ],
  "events": [
    {
      "event_uuid": "evt-uuid-1",
      "event_type": "CARTON_COMPLETED",
      "event_time": "2026-10-05T14:18:00",
      "reference_doctype": "WMS Carton Activity",
      "reference_name": "ASN:WH-MAIN:CRT-001:SESSION-abc"
    }
  ]
}
```

**Idempotency:**

- **`activity_key`** — stable unique key from WMS (same key on updates). ERP upserts one **WMS Carton Activity** row.
- **`event_uuid`** — optional; duplicates ignored in **WMS Integration Event Log**.

**Direction values:** `ASN_RECEIVE` | `TRANSFER_OUT` | `TRANSFER_IN` (or long form `ASN Receive`, etc.).

**Suggested `activity_key` patterns:**

| Flow | Pattern |
|------|---------|
| ASN receive | `ASN:{warehouse}:{carton_id}:{session_id}` |
| MR transfer out | `MR-OUT:{warehouse}:{carton_id}:{session_id}` |
| Transfer in | `TI:{warehouse}:{carton_id}:{session_id}` |

**Response:** `{ "status": "ok", "upserted": [...], "processed_events": [...], "skipped_events": [...] }`

---

### 4.2 Push management dashboard snapshot

**Method (either):**

- `POST printechs_wms.api.wms_dashboard.upsert_snapshot` ← **Printechs-WMS-API publish**
- `POST printechs_wms.api.wms_tracking_push.receive_dashboard_snapshot` (same handler)

**When to call:** Every **30–60 seconds** (same scheduler loop as tracking, or immediately after tracking batch).

**Body:**

```json
{
  "warehouse": "WH-MAIN",
  "company": "Mohammed Abdullah Almousa Trading Company",
  "as_of_utc": "2026-10-05T14:20:00",
  "display_timezone": "Asia/Riyadh",
  "wms_server_id": "wms-api-prod-1",
  "event_sequence": 120045,
  "replication_lag_seconds": 8,
  "payload_version": 1,
  "dashboard": {
    "kpis": {
      "asns_open": 3,
      "asn_cartons_completed_today": 42,
      "asn_cartons_in_progress": 2,
      "asn_cartons_outstanding": 258,
      "mr_outstanding_count": 15,
      "open_pick_tasks": 8,
      "pickers_active": 4,
      "posting_queue_failed": 1
    },
    "asn_summary": [
      {
        "asn_ref": "ASN-2026-00123",
        "supplier": "SUP-001",
        "expected_cartons": 300,
        "completed_total": 50,
        "completed_today": 12,
        "in_progress": 1,
        "outstanding": 250,
        "first_carton_started_at": "2026-10-05T08:00:00",
        "last_carton_completed_at": "2026-10-05T14:18:00",
        "pr_posted_batches": 2,
        "pr_pending_batches": 1
      }
    ],
    "mr_summary": [
      {
        "material_request": "MAT-MR-2026-05038",
        "store": "Store A",
        "requested_qty": 100,
        "dispatched_qty": 40,
        "in_process_qty": 10,
        "remaining_qty": 50,
        "active_wave_ref": "WAVE-2026-001",
        "open_tasks": 2
      }
    ],
    "active_receiving_cartons": [
      {
        "wms_carton_id": "CRT-099",
        "asn_ref": "ASN-2026-00123",
        "picker_name": "Sara",
        "started_at": "2026-10-05T14:10:00",
        "elapsed_active_minutes": 10,
        "status": "Open"
      }
    ],
    "worker_performance_today": [
      {
        "picker_user_id": "picker01",
        "picker_name": "Ahmed",
        "cartons_completed": 8,
        "verified_pieces": 320,
        "task_types": ["ASN Receive", "Transfer Out"]
      }
    ],
    "exceptions": {
      "open_audit_cases": 1,
      "posting_failures": [
        {
          "source_type": "ASN",
          "source_id": "BATCH-01",
          "error": "timeout"
        }
      ]
    }
  }
}
```

**Idempotency:** Monotonic **`event_sequence`** from WMS; ERP stores latest snapshot per warehouse (overwrite). WMS should never send lower sequence unless full refresh is intentional.

**Response:** `{ "status": "ok", "warehouse": "WH-MAIN", "event_sequence": 120045, "as_of_utc": "..." }`

---

### 4.3 Sync health (scheduler)

**Method:** `GET printechs_wms.api.wms_tracking_push.get_sync_status?warehouse=WH-MAIN`

Use after push to verify ERP received data (optional).

---

### 4.4 HQ read APIs (ERP desk / future page)

| Method | Purpose |
|--------|---------|
| `printechs_wms.api.wms_dashboard.get_management_dashboard` | Parsed snapshot + stale warning |
| `printechs_wms.api.wms_dashboard.get_picker_productivity` | Report from **WMS Carton Activity** |
| `printechs_wms.api.wms_dashboard.get_asn_activity_summary` | Carton list for one ASN |

Example:

```
GET /api/method/printechs_wms.api.wms_dashboard.get_management_dashboard?warehouse=WH-MAIN
```

---

## 5. WMS API / MySQL — what to build

### 5.1 Tracking outbox (new table suggested)

| Column | Purpose |
|--------|---------|
| `id` | PK |
| `activity_key` | Same as ERP |
| `payload_json` | Full activity row |
| `created_at` | |
| `erp_pushed_at` | NULL until ACK |
| `attempt_count` | |

**On carton start/complete** (existing Mobile flows): upsert MySQL operational tables **and** insert/update outbox.

**Scheduler step `pushTrackingToErp`:**

1. SELECT outbox WHERE `erp_pushed_at IS NULL` LIMIT 200 ORDER BY id.
2. POST `receive_tracking_batch`.
3. On `status: ok`, set `erp_pushed_at = NOW()`.

### 5.2 Dashboard aggregator (new function)

Single SQL/view layer in WMS API (reuse logic from `/api/dashboard/pending` if it exists):

- ASN expected/completed/today/outstanding per ASN header.
- MR fulfillment from `wms_mr_fulfillment_line` + open tasks count from `wms_picking_task`.
- Active cartons from inbound/receive sessions.
- Picker today stats from completed carton records **before** push (or from same query as activities).

Call **`receive_dashboard_snapshot`** with result JSON.

### 5.3 Scheduler order (extend Desktop cron or API `node-cron`)

```text
every 5–15 min:  pullMaterialRequests(), pullAsns(), pullTransferOrders()
every 1–2 min:   drainPostingOutbox()          // existing PR/SE
every 1–2 min:   pushTrackingToErp()           // NEW
every 30–60 s:   pushDashboardSnapshotToErp()  // NEW
on failure:      exponential backoff; do not block warehouse scans
```

**Mobile:** no change for dashboard. Only ensure carton APIs write **started_at / finished_at / picker / session** to MySQL and outbox.

**Desktop:** if cron lives in Desktop today, add the two new steps calling the **same HTTP client** you use for ERP pull/push. No new Desktop UI required for HQ.

---

## 6. Mapping management questions → data

| Management question | WMS computes | ERP stores |
|--------------------|--------------|------------|
| Who picked more cartons today? | Group completed cartons by picker | **WMS Carton Activity** + `get_picker_productivity` |
| ASN started / completed / remaining | ASN + carton stats | Snapshot `asn_summary` + Activity rows |
| MR remaining / in-process | fulfillment lines + tasks | Snapshot `mr_summary` + ERP **Material Request** / SE |
| Live open cartons | Active sessions | Snapshot `active_receiving_cartons` + Activity `status=Open` |
| PR/SE not posted yet | batch/job status | Snapshot `exceptions.posting_failures` + **WMS Posting Queue** |

---

## 7. Existing ERP push/pull (unchanged)

Continue using:

- Pull: `printechs_wms.api.material_request.get_material_transfer_requests`, `wms_sync.get_asns_for_wms`, etc. — see `doc/CURSOR_WMS_CLIENT_INTEGRATION.md`.
- Push: partial PR, `mr_dispatch_session`, etc.

Tracking/dashboard push is **additional**; it does not replace PR/SE posting.

---

## 8. Testing on dev site

```bash
# After bench migrate on site moosa.local:

curl -X POST 'https://moosa.local/api/method/printechs_wms.api.wms_tracking_push.receive_dashboard_snapshot' \
  -H 'Content-Type: application/json' \
  -H 'Authorization: token KEY:SECRET' \
  -H 'X-WMS-Integration-Key: YOUR_INBOUND_KEY' \
  -d '{"warehouse":"Stores - MAATC","payload_version":1,"event_sequence":1,"dashboard":{"kpis":{"asn_cartons_completed_today":1}}}'
```

Open **WMS Dashboard Snapshot** list in ERP. Call `get_management_dashboard` from API console.

---

## 9. Phased delivery

| Phase | ERP | WMS API / scheduler | Mobile |
|-------|-----|---------------------|--------|
| **1 (this pass)** | DocTypes + push/receive APIs + read APIs | Outbox + snapshot builder + schedule | Ensure carton start/complete fields persisted |
| **2** | Workspace Page / Number Cards consuming `get_management_dashboard` | Tune KPI SQL vs BRD §12.1 | — |
| **3** | Script Reports (ASN performance, daily ops) | Hourly snapshot history (optional) | — |

---

## 10. BRD v6 alignment

- §11.2 operational events → **receive_tracking_batch** + **WMS Carton Activity** (not full wave/task DocTypes).
- §12.1 control tower → **receive_dashboard_snapshot** + ERP page (Phase 2).
- §12.2 reports → **WMS Carton Activity** + `get_picker_productivity`; extend with Query Reports later.
- Replication lag → `replication_lag_seconds`, `last_wms_push_at`, `dashboard_stale_warning_seconds`.

---

## 11. Files added in `printechs_wms` (ERP)

| Path | Role |
|------|------|
| `doctype/wms_carton_activity/` | Carton-level tracking rows |
| `doctype/wms_dashboard_snapshot/` | Latest KPI JSON per warehouse |
| `api/wms_tracking_push.py` | Inbound push from WMS |
| `api/wms_dashboard.py` | HQ read APIs |
| `doctype/wms_integration_settings/` | Inbound key + stale warning |

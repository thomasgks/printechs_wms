# Cursor AI Script — WMS vs ERPNext Dashboard Gap

FINAL BASELINE — MANAGEMENT LIVE DASHBOARD

Local root: E:\Printechs-WMS-Site
Mobile: E:\Printechs-WMS-Site\Printechs WMS Mobile
API: E:\Printechs-WMS-Site\Printechs-WMS-API
Desktop: E:\Printechs-WMS-Site\Printechs-WMS-Desktop
ERPNext app (if present): search `printechs_wms`

MANDATORY:
- Analysis and comparison ONLY. Do not create tables, DocTypes, screens, or APIs in this pass.
- Preserve current Desktop/Mobile UI and working modules.
- Physical Inventory / Cycle Count stays unchanged unless a gap is listed.
- Never connect DEV/UAT to production.
- ERPNext remains posted financial/stock authority.
- Central WMS remains operational authority for cartons, bins, sessions, tasks, reservations.
- No ERP call per scan. No full warehouse sync in normal scanning.
- One dashboard payload for Desktop, Mobile, and later ERPNext. Do not invent a second truth.
- Analyze first, return the gap matrix, then STOP for approval.

Work across: WMS API schema, WMS MySQL, Desktop dashboard, Mobile `/api/dashboard/pending`, ERPNext DocTypes used by `printechs_wms`.

---

## PURPOSE

Management wants a realtime board like Desktop/Mobile, hosted later in ERPNext, covering:

- ASN inbound
- Transfer Order / Transfer In
- MR → Task → Pick → Dock → Pack/Seal → Dispatch → Stock Entry
- Physical count / Cycle Count status
- ERP posting health (PR / SE / retry)

WMS does not have every table or ERPNext DocType for that board. This script inventories what exists, what ERPNext already owns, and what is missing so development can be planned.

---

## 1. ANALYSIS ONLY — INVENTORY

Map and list, do not change:

### 1.1 WMS MySQL tables (actual DB + `operationalSchema.js`)

For each table: name, purpose, key status columns, whether it is created in `ensureOperationalSchema`, whether it exists in this environment.

Known WMS operational tables to check:

| Table | Expected use |
| --- | --- |
| `tabAdvanceShippingNotice` | ASN header |
| `tabInboundSession` | Receiving session |
| `tabInboundReceiveLine` / receiving carton tables | ASN receive lines |
| `wms_receiving_batch` / `wms_receiving_batch_carton` | Partial PR batch |
| `tabTransferOrder` / `tabTransferOrderItem` | TO from ASN |
| `tabTransferIn` | Transfer In |
| `tabPutawayTask` / `tabPutawayLine` | Putaway |
| `tabSortBox` | ASN sort box |
| `tabTransferCarton` | TC (ASN + wave) |
| `tabMaterialRequest` | MR header (often synced from ERP) |
| `wms_mr_fulfillment_line` | requested / dispatched / ERP-posted qty |
| `wms_picking_wave` / `wms_picking_wave_mr` | Wave + MR allocation |
| `wms_wave_stock_allocation` | Reserved pick stock |
| `wms_picking_task` / `wms_picking_task_line` | Assign / pick |
| `wms_reservation` | Active reserve |
| `wms_wave_picking_container` / `wms_wave_container_line` | Pick container |
| `wms_dock_sort_session` / `wms_dock_sort_line` | Dock sort |
| `wms_store_distribution_carton` | Dest carton Close |
| `wms_mr_dispatch_session` / `wms_mr_dispatch_carton` | Dispatch + SE ref |
| `wms_integration_job` | ERP outbox / retry |
| `tabStockLedger` / `tabCartonStock` | WMS stock |
| `tabCycleCountTask` / `tabCycleCountLine` | Physical count |
| `wms_audit_session` / `wms_stock_discrepancy` | Audit |
| `wms_registered_device` / `wms_mobile_session` | Floor / handhelds |
| `tabWmsScanEvent` | Scan audit (PICK_ITEM, PACK_BOX_TO_TC, …) |

Also list any other `tab*` / `wms_*` tables that feed inbound, outbound, or count.

### 1.2 ERPNext DocTypes (posted authority)

Confirm which exist in the ERP site / `printechs_wms` app and which WMS already posts:

| DocType | Role |
| --- | --- |
| Material Request | Source demand |
| Warehouse (type Store) | Store master |
| Purchase Receipt | ASN receive posting |
| Stock Entry | MR dispatch / TO / close-carton WMS stock |
| Delivery Note / Transfer related | only if used |
| Stock Reconciliation | Physical count posting |
| Item / Bin / Warehouse | Masters |

Note: ERPNext has **no** native DocType for wave, pick task, dest carton, dock sort, reservation, or handheld session.

### 1.3 Current dashboard API

Read `GET /api/dashboard/pending` (`dashboardController.js`).

Today it returns only:

- ASN pending / receiving
- Putaway remaining
- Transfer In pending
- MR pending / partially picked
- Open pick tasks
- MRs with no task
- People / handhelds

It does **not** yet return: dock, sealed TC, dispatched waiting SE, SE failed, TO pipeline, cycle count stages, PR pending.

### 1.4 Desktop / Mobile / ERPNext UI

- Desktop: Management Dashboard / pending board screens
- Mobile: Home → Dashboard tab
- ERPNext: Workspace / Page / Number Cards if any WMS board exists

---

## 2. PIPELINE TO COMPARE (SOURCE OF TRUTH)

For every stage below, fill:

`KPI | Owner (WMS table / ERP DocType / none) | Exists now? | Can dashboard count it today? | Gap | Do not duplicate in ERPNext?`

### A. Inbound — ASN

1. ASN submitted / open  
2. Receiving in progress (session)  
3. Partial receive / batch waiting PR  
4. PR posted / PR failed (`wms_receiving_batch.erp_push_status` or `wms_integration_job`)  
5. Sort box closed, waiting TC / putaway  
6. Putaway remaining  
7. ASN closed  

### B. Transfer Order / Transfer In

1. TO open (from ASN or store transfer)  
2. Transfer In pending receive  
3. Transfer In putaway  
4. TO Stock Entry posted / failed  

### C. Outbound — MR → Task → Pick → Dock → Seal → Dispatch → SE

1. MR outstanding (`requested − dispatched`)  
2. MR in wave / allocated  
3. Task assigned / in progress / no task  
4. Picked, not yet dock-sorted  
5. At dock / sorting  
6. Dest carton closed (WMS stock moved, not yet in TC)  
7. Packed into TC, TC open  
8. TC sealed, waiting dispatch  
9. Dispatched, SE pending  
10. Stock Entry posted  
11. Stock Entry failed / retry  
12. MR fully fulfilled  

Quantity rule (do not change):  
`remaining = requested − cumulative successfully dispatched`

Close dest carton = WMS stock move.  
Seal TC = physical group, no WMS stock post.  
Dispatch = ERP Stock Entry queue.

### D. Physical count

1. Count task open / in progress  
2. Waiting approval  
3. Posted as Stock Reconciliation  
4. Failed / retry  

Do not rebuild Cycle Count.

### E. Floor / devices

1. Pickers active  
2. Receivers active  
3. Handhelds online / last activity  

---

## 3. GAP RULES

Mark each KPI as one of:

| Mark | Meaning |
| --- | --- |
| HAVE | Table/DocType exists and dashboard can count it |
| HAVE-NO-CARD | Data exists, dashboard API does not expose it |
| ERP-ONLY | Exists only in ERPNext after posting |
| MISSING-WMS | Need a WMS table or status column (propose, do not create) |
| MISSING-ERP | Need an ERPNext custom field or report only, not a new operational DocType |
| DO-NOT-COPY | Must stay WMS-only (wave, reservation, dest carton, dock line, device session) |

Do **not** propose ERPNext DocTypes for: Picking Wave, Picking Task, Dock Sort, Store Distribution Carton, Reservation, Mobile Session.

Do **not** propose WMS tables that copy Material Request, Item, or Warehouse masters. Those stay synced from ERPNext.

If a stage has no table, propose the **smallest** WMS column or status — prefer existing `status` / `erp_push_status` over a new table.

---

## 4. DELIVERABLE (THIS PASS)

Return one document with:

1. Inventory of WMS tables found vs missing in this environment.  
2. Inventory of ERPNext DocTypes used today (PR, SE, MR, Stock Reconciliation, Warehouse Store).  
3. Full pipeline matrix from section 2 with marks from section 3.  
4. Dashboard API gaps: fields `/api/dashboard/pending` should add later (no code now).  
5. ERPNext host options only (Workspace + Page calling WMS API). No new ERP operational DocTypes.  
6. Phased build list for later approval:
   - Phase 1: extend WMS dashboard API from existing tables only  
   - Phase 2: ERPNext Workspace page (same API)  
   - Phase 3: only if matrix proves a real missing WMS status (list exact table/column)  
7. Risks: double count (picked vs remaining), SE vs Close carton, TO vs Transfer In, cycle count vs Stock Reconciliation.

STOP. Do not implement.

---

## 5. LATER IMPLEMENTATION (OUT OF SCOPE UNTIL APPROVED)

Only after the gap matrix is approved:

- Extend `GET /api/dashboard/pending` (or `GET /api/dashboard/management`) so Desktop, Mobile, and ERPNext share one payload.  
- Add cards: dock left, sealed TC, dispatch waiting SE, SE failed, PR pending, cycle count open.  
- ERPNext Workspace **Warehouse Live** embeds that API. Refresh 15–30 seconds.  
- Optional: write `wms_stage` on MR/ASN at stage change only (not per scan).

---

## TESTS (WHEN IMPLEMENTING LATER)

- ASN open vs receiving vs PR posted do not double-count.  
- MR remaining = requested − dispatched, not requested − picked.  
- Sealed TC is not counted as dispatched.  
- Dispatch without SE stays on SE pending.  
- Failed SE stays visible until retry success.  
- Cycle count open ≠ Stock Reconciliation posted.  
- Desktop, Mobile, ERPNext show the same counts for the same timestamp.

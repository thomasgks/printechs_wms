# Cursor AI Script — ERPNext Backend v6


FINAL BASELINE — CUSTOMER-CONFIRMED BRD v6

Local root: E:\Printechs-WMS-Site
Mobile: E:\Printechs-WMS-Site\Printechs WMS Mobile
API: E:\Printechs-WMS-Site\Printechs-WMS-API
Desktop: E:\Printechs-WMS-Site\Printechs-WMS-Desktop

MANDATORY:
- Preserve current Desktop/Mobile UI and working modules.
- Do not rebuild from scratch.
- Physical Inventory / Cycle Count stays unchanged.
- Never connect DEV/UAT to production.
- Analyze first, list exact files/API/DB changes, then STOP for approval.
- Mobile/Desktop use central WMS API for stock-changing actions.
- ERPNext remains posted financial/stock authority.
- Central WMS remains operational authority for cartons/bins/sessions/tasks/reservations.
- No ERP call per scan and no full warehouse sync in normal scanning.
- All write operations must be idempotent and auditable.


Target custom app: `printechs_wms_next`.

## 1. ANALYSIS ONLY
Inspect existing ERPNext version, custom apps, WMS integrations, Material Request, Purchase Receipt, Stock Entry, transfer-in/goods-in-transit, custom DocTypes and reports.
Return architecture map, reusable methods, proposed DocTypes, methods, permissions, migrations, tests, and exact file list. STOP for approval.

## 2. ERP RESPONSIBILITIES
ERPNext handles submitted source documents, PRs, Stock Entries/Material Transfers, approved transfer corrections, WMS operational tracking DocTypes, picker/carton timing, receiving batches, Picking Wave/MR fulfillment tracking, stock audit/discrepancy tracking, dashboards/reports, integration status and ERP references.

Operational WMS events are separate from financial stock posting.

## 3. REVISED MATERIAL REQUEST MODEL
Expose submitted MRs with:
- MR no, store/destination, source warehouse
- requested qty by line
- cumulative dispatched qty
- in-process qty
- remaining qty
- native ERP status

Outstanding MR = any line with remaining qty > 0.

Per-line business rule:
remaining_qty = requested_qty - cumulative_successfully_dispatched_qty

Also track reserved, picked, at-dock, packed, dispatched and ERP-posted quantities separately.

### Picking Wave
One MR may be in many Picking Waves.
One Picking Wave may include many MRs.
Do not merge original MRs.

Create/track logical records:
- WMS Picking Wave
- WMS Picking Wave MR
- WMS Picking Wave Allocation
- WMS Picking Task
- WMS Picking Task Line
- WMS Wave Container
- WMS Dock Sort Event
- WMS Store Distribution Carton
- WMS MR Fulfillment

### Multiple transfers for one MR
One MR may create multiple Store Transfers / ERP Stock Entries over multiple days.
Validation:
cumulative_previous_dispatch + current_dispatch <= MR requested qty

After successful dispatch posting:
- store ERP ref
- update cumulative fulfillment
- if remaining > 0 => Outstanding
- if remaining = 0 => Fully Fulfilled

Do not create Stock Entry when pick task, wave container, or dock sort completes. Create at approved dispatch confirmation only.

Recommended WMS statuses:
Submitted/Open, Outstanding, Allocated to Wave, Partially Picked, Picked, At Dock, Partially Packed, Packed, Partially Dispatched, Fully Fulfilled, Awaiting Stock, Closed Short.

## 4. ASN
Keep confirmed design:
- ASN + Device + Picker session
- exclusive carton lock
- carton start/pause/resume/finish timing
- operational update on carton completion
- no PR per carton
- Complete Batch creates partial PR
- immutable batch/carton link
- multiple PRs per ASN
- urgent store distribution after successful partial PR
- short/over/damaged/wrong SKU handling
- approved excess can create additional PR without duplicate posting

## 5. TRANSFER IN
Track dispatched vs received by carton/item.
Short: accept verified qty and keep unresolved difference.
Over: hold excess and resolve via transfer correction/supplementary Stock Entry, never Purchase Receipt.

## 6. TARGETED STOCK AUDIT
Create/track audit, finding, discrepancy, correction, approval.
Missing from Carton must create discrepancy, protect disputed qty, and NOT immediately reduce total stock.
If found elsewhere, link to same discrepancy and correct existing stock association.
True shortage only after investigation/approval.
Physical Inventory unchanged.

## 7. OPERATIONAL EVENT STREAM
Events include:
task created/assigned, carton open, scan result, pause/resume, carton complete, receiving batch confirm, wave create/release, task start/complete, wave container complete, dock sort start/complete, destination carton seal, dispatch confirm, MR partial/full fulfillment, discrepancy open/resolve, correction approve/complete.

Use immutable event_id and idempotent ERP-side upsert.

## 8. DASHBOARD/REPORTS
Show Submitted MR, Outstanding MR, Picking Waves, task progress, At Dock, Dock Sort Pending, cartons pending dispatch, Partially/Fully Fulfilled MRs, Transfers Today, ASN, Transfer In, ERP Pending, discrepancies, active pickers, timing, replication lag.

MR drilldown: requested, dispatched, in-process, remaining, waves, transfers, cartons, ERP refs.

## 9. RETRY SAFETY
Unique keys for event, wave, task, reservation, receiving batch, dispatch, PR and Stock Entry.
If response is lost after ERP accepts a document, retry must detect existing ERP document.

## DELIVERABLE
Return schema, child tables, methods, roles, dashboards, migrations, tests and exact files. STOP.

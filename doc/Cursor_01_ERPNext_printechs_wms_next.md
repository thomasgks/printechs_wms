# Cursor AI Script — ERPNext WMS Application


# IMPORTANT PROJECT RULES

This is a development copy of the customer's existing WMS system.

Local project root:
`E:\Printechs-WMS-Site`

Existing application folders:
- Mobile: `E:\Printechs-WMS-Site\Printechs WMS Mobile`
- API: `E:\Printechs-WMS-Site\Printechs-WMS-API`
- Desktop: `E:\Printechs-WMS-Site\Printechs-WMS-Desktop`

Do **not** rename these folders.
Do **not** rebuild the existing applications from scratch.
Preserve existing working functionality and user interface unless a BRD requirement explicitly requires a change.

Development safety rules:
1. Never connect development or UAT builds to the customer's production database or production ERPNext site.
2. Before changing code, first inspect the complete project and produce:
   - architecture/dependency map,
   - current workflow summary,
   - BRD gap analysis,
   - exact files proposed for modification,
   - database/API migration impact,
   - test cases.
3. Do not modify code until I approve the proposed implementation plan.
4. Physical Inventory / Cycle Count business behavior must remain unchanged.
5. Existing production backups, installers and source baseline must remain untouched.
6. Every stock-changing request must be idempotent and safe against duplicate submission.
7. Mobile and Desktop must use the central WMS API for operational stock-changing actions.
8. ERPNext must remain the posted financial/stock-document authority.
9. Central WMS owns operational carton/bin/session/reservation state.
10. All new features must have audit trail fields: user, device, start time, finish time, status, source document, transaction reference, and timestamps where applicable.


## Target ERPNext custom app

Create or develop a separate ERPNext custom app named:

`printechs_wms_next`

Do not create it inside any of the three Windows application folders above. It belongs inside the ERPNext development bench, for example:

`/home/erpnext/frappe-bench/apps/printechs_wms_next`

Before creating the app, verify:
- customer ERPNext version,
- development ERPNext version,
- existing custom apps,
- whether an existing Printechs WMS app already exists,
- naming conflicts.

If `printechs_wms_next` already exists, analyze it instead of recreating it.

## Objective

Implement the ERPNext side of the approved WMS BRD while keeping warehouse floor execution in the central WMS API/database.

ERPNext responsibilities:
- source documents,
- Purchase Receipts,
- Stock Entries / Material Transfers,
- Transfer In completion as agreed,
- operational WMS tracking DocTypes,
- user/carton performance records,
- discrepancy/audit records,
- integration status,
- management dashboard and reports.

## Phase 1 — Analysis only

Inspect the ERPNext development site and existing integration code.

Produce:
1. current ERP/WMS integration map;
2. list of existing APIs used by Desktop/API/Mobile;
3. list of reusable methods;
4. required new DocTypes;
5. required API endpoints/methods;
6. required permissions/roles;
7. ERP posting and retry design;
8. dashboard/report design;
9. migration strategy;
10. tests.

Do not implement until approved.

## Phase 2 — Required DocTypes

Design these DocTypes (names can be refined but business purpose must remain):

1. WMS Warehouse Task
2. WMS Receiving Session
3. WMS Carton Activity
4. WMS Receiving Batch
5. WMS Transfer Activity
6. WMS Stock Discrepancy
7. WMS Stock Audit Session
8. WMS Stock Audit Detail
9. WMS Correction Approval
10. WMS Integration Log

Important fields for carton activity:
- external_reference
- source_type
- source_document
- carton_no
- item_code where relevant
- warehouse
- location/bin
- picker/user
- device_id
- session_id
- start_time
- pause_duration
- resume_time if required
- finish_time
- active_duration
- quantity
- status
- discrepancy_status
- erp_reference
- created/modified timestamps

## Phase 3 — ASN receiving

Implement operational updates separately from financial receipt posting.

Rules:
- every completed mobile carton updates WMS operational receiving progress;
- operational progress may be pushed to ERPNext WMS tracking tables immediately;
- completing a carton does NOT create a Purchase Receipt;
- an authorized user confirms a receiving batch;
- only completed, verified, unposted cartons can enter the batch;
- batch/carton association must be immutable after posting;
- one ASN can generate multiple partial Purchase Receipts;
- original ASN remains open until fully received or formally closed.

Support:
- normal receipt,
- short receipt,
- over receipt,
- partial receipt,
- end-of-shift batch,
- urgent store-distribution batch.

Short ASN:
- receive actual accepted quantity;
- create discrepancy;
- keep balance outstanding or close short after approval.

Over ASN:
- do not auto-post excess;
- place excess in exception/holding state;
- supervisor/purchasing approval required;
- if approved after a prior receipt, support additional Purchase Receipt without duplicating previously posted quantity;
- if rejected, support return/quarantine/correction workflow.

## Phase 4 — Transfer Out / Transfer In

Transfer Out:
- ERP Stock Entry/Material Transfer is created at dispatch confirmation, not per scan/carton completion.
- preserve source Material Request/store allocation reference.
- support multiple-store picking while keeping each store separately traceable.

Transfer In:
- compare dispatched quantity vs physically received quantity.
- short: receive actual verified quantity and create discrepancy.
- over: hold excess quantity for investigation; do not create Purchase Receipt.
- approved corrections must use the correct stock-transfer mechanism.

## Phase 5 — Stock audit / correction

Implement targeted audit records without changing Physical Inventory.

Audit types:
- Location Audit
- Carton Audit
- Item Audit

Required workflow:
1. scan location;
2. list expected cartons;
3. open carton;
4. scan/verify expected items;
5. if correct: mark verified;
6. if expected item is missing: create "Missing from Carton" discrepancy;
7. disputed quantity becomes unavailable for new allocation after checking active reservations;
8. continue audit;
9. if found in another carton/location, link the finding to the same discrepancy;
10. after authorization, move/correct the existing stock association;
11. do not create a shortage + new receipt for the same physical stock;
12. if not found, leave discrepancy unresolved for supervisor investigation;
13. actual quantity adjustment requires separate approval.

## Phase 6 — Dashboard and reports

Create ERPNext management views for:
- Open ASNs
- Receiving in progress
- Cartons completed today
- Partially received ASNs
- Pending ERP posts
- Active pickers
- Transfer Out
- Transfer In
- Open stock discrepancies
- Missing-from-carton cases
- Over/short cases
- Blocked/disputed stock
- Average resolution time
- Cartons completed per picker
- Avg handling time
- pause time
- audit/investigation time separately from normal picking time

## Phase 7 — Integration safety

Use unique external IDs for every WMS event and document posting.
Prevent duplicate:
- Purchase Receipt
- Stock Entry
- activity record
- discrepancy
- receiving batch

Separate:
- ERP posting status
- stock refresh/reconciliation status

If ERP post succeeds and refresh fails, retry refresh only.

## Deliverables before coding

Return:
- proposed DocType schema,
- API specification,
- file list,
- migration plan,
- test plan,
- implementation phases.

STOP and wait for my approval before changing code.

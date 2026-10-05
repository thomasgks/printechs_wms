# WMS Desktop & Mobile — ERP pull policy

**Goal:** Keep desktop and mobile datasets small. Only **submitted** demand documents sync by default. **Completed / fully transferred** work is excluded from the default pull; users can opt in via filters.

Applies to **Material Request** (store transfer, Option 1), **WMS ASN** (inbound), and **WMS Transfer Order** (ASN-based distribution; Option 2 store TO later).

---

## Default sync rules (ERP → Desktop / Mobile)

| Document | Include in default pull | Exclude from default pull |
|----------|-------------------------|---------------------------|
| **Material Request** | `docstatus = 1` (Submitted) | `docstatus = 0` (Draft), `2` (Cancelled) |
| **Material Request** (status) | **Pending**, **Partially Received** (partial transfer) | **Transferred**, **Stopped**, **Cancelled** |
| **WMS ASN** | `docstatus = 1` (Submitted) | `docstatus = 0` (Draft), `2` (Cancelled) |
| **WMS ASN** (status) | **Open** (and any non-terminal status you use for active receiving) | **Completed**, **Cancelled** |
| **WMS Transfer Order** | `docstatus = 1` (Submitted) | `docstatus = 0` (Draft), `2` (Cancelled) |
| **WMS Transfer Order** (status) | **Released**, **Picking**, **Packed**, **Dispatched** (active pipeline) | **Completed**, **Cancelled** (and header **Draft** while `docstatus = 0`) |

**Not synced by default:** draft plans, closed/completed demand, cancelled lines of business.

**Rule:** No MR, ASN, or TO document may reach WMS Desktop or Mobile unless **`docstatus = 1`** on ERP (submitted/amended doc). Draft Excel imports or in-progress ERP edits stay ERP-only until submit.

---

## API behaviour (target — align all pull endpoints)

### Material Request

| Endpoint | Today | Target |
|----------|-------|--------|
| `material_request.get_material_transfer_requests` | Default `docstatus=0` (Draft) | Default **`docstatus=1`**, exclude terminal **`status`** (see above) |

**Query params (additive):**

| Param | Default | Purpose |
|-------|---------|---------|
| `docstatus` | `1` | Only submitted MRs unless explicitly overridden (admin/debug). |
| `exclude_completed` | `1` | When `1`, omit `Transferred` / `Stopped` / `Cancelled`. |
| `status` | — | Optional explicit allow-list (e.g. `Pending,Partially Received`). |
| `include_completed` | `0` | When `1`, include **Transferred** MRs (history / audit pull). |
| `modified_after` | — | Delta sync (desktop). |

**Line-level (MR pull v2):** Optionally omit lines where `pending_qty <= 0` when `exclude_completed_lines=1` (same session as header filter).

### WMS ASN

| Endpoint | Today | Target |
|----------|-------|--------|
| `wms_sync.get_asns_for_wms` | Forces `docstatus=1` | Keep; add **status exclude** Completed/Cancelled by default. |
| `pull_sync.get_asns_for_wms` | **No** docstatus filter (commented out) | **Same as `wms_sync`:** `docstatus=1` + exclude Completed/Cancelled. |

**Query params:**

| Param | Default | Purpose |
|-------|---------|---------|
| `exclude_completed` | `1` | Omit ASN `status` in (`Completed`, `Cancelled`). |
| `include_completed` | `0` | History / reporting pull. |
| `modified_after` | — | Delta sync. |

### WMS Transfer Order

| Endpoint | Today | Target |
|----------|-------|--------|
| `wms_sync.get_tos_for_wms` | Forces `docstatus=1` | **Keep**; add default **status exclude** `Completed`, `Cancelled`. |
| Any future TO pull (desktop/offline) | — | Same rules: **`docstatus=1` mandatory**, cannot override to `0` from desktop/mobile sync clients. |

**Query params (same pattern as ASN):**

| Param | Default | Purpose |
|-------|---------|---------|
| `exclude_completed` | `1` | Omit TO `status` in (`Completed`, `Cancelled`). |
| `include_completed` | `0` | History / audit pull. |
| `modified_after` | — | Delta sync. |

**Note:** Store-replenishment TO (Option 2, no ASN) will use this same pull policy when introduced.

---

## Desktop & Mobile UI (client-side)

ERP/middleware returns the **default active set**. Apps add **local filters** (no second full sync required for hide/show):

| Filter | Behaviour |
|--------|-----------|
| **Active only** (default) | Show synced open/partial MR, ASN & TO only. |
| **Show completed** | Include records already marked completed/transferred in local DB (or trigger `include_completed=1` refresh). |
| **Hide from my list** | User/system flag on **local** or middleware copy (does not delete ERP doc). |

**Completed / transferred handling:**

- When MR becomes **Transferred**, ASN **Completed**, or TO **Completed**, next delta sync **drops** them from default pull (or marks them archived locally).
- Optional **“Completed work”** screen uses `include_completed=1` or local archive with date range.

---

## Middleware (Printechs WMS API)

1. **Initial sync / scheduled pull:** call ERP with defaults (`docstatus=1`, `exclude_completed=1`).
2. **Store only active** rows in central DB for mobile unless `include_completed` requested.
3. **Propagate** same filters to mobile pull endpoints (mirror ERP params).
4. **Do not** push Draft MR, ASN, or TO to desktop/mobile for operational screens.

---

## Relation to store transfer (Option 1)

- Warehouse only sees **submitted** MRs with **pending qty**.
- **Dispatch session** (Draft SE) is created from those MRs; when MR hits **Transferred**, it falls off the default list.
- See `doc/MR_STORE_TRANSFER_OPTION1.md`.

---

## Implementation checklist (when coding)

- [x] Change MR API default `docstatus` to `1` and add status / pending filters.
- [x] Unify `pull_sync.get_asns_for_wms` with `wms_sync` docstatus + status rules.
- [x] `wms_sync.get_tos_for_wms`: enforce `docstatus=1` + default exclude Completed/Cancelled.
- [x] MR dispatch session APIs (`mr_dispatch_session.py`).
- [ ] Desktop & mobile: default view + “Show completed” toggle.
- [ ] Middleware: mirror pull filters and dispatch proxy.
- [ ] Document params in middleware OpenAPI / internal wiki.
- [ ] Delta sync: remove or archive local rows when ERP status becomes terminal.

# WMS picking ↔ ERPNext Pick List integration

## Two systems today

| Layer | Role today |
|-------|------------|
| **WMS (mobile / central API)** | Scan **source bin + source carton**, pack **destination carton**, update **WMS Stock Balance / ledger** |
| **ERP Pick List (`STO-PICK-…`)** | Standard ERP document from **Material Request**; drives **MR `picked_qty`** and **`Stock Entry.pick_list`** |
| **Gap** | WMS picks were **not** writing to Pick List; backend briefly **auto-created** a submitted PL (e.g. `STO-PICK-2026-00001`) only to fill the SE field — **not** true integration |

**WMS Desktop** does **not** sync Pick Lists. Pick Lists are viewed in **ERPNext** (Stock → Pick List) or via new APIs below.

---

## Target model (recommended)

```text
Material Request (submitted)
        ↓
Pick List (ERP) — one open PL per MR wave / per MR
        ↓  picked_qty updated from WMS scans
WMS dispatch session (cartons, bin, carton)
        ↓
Stock Entry (in-transit) — pick_list + pick_list_item on each line
        ↓
Store transfer-in (receipt SE)
```

**Rule:** WMS is **source of truth for bin/carton**; ERP Pick List is **source of truth for “how much picked vs transferred”** at ERP UI level.

---

## Phase 1 — Link + qty sync (minimal)

### ERP (`printechs_wms` — to implement)

| Step | API / behaviour |
|------|------------------|
| 1. Start dispatch | `start_mr_dispatch_session` returns `pick_list_no`: use existing **open** PL for MR, else create **Draft** PL from MR (`create_pick_list`), **do not submit** yet |
| 2. Each carton append | `append_mr_dispatch_carton`: after WMS ledger, **add qty** to matching **Pick List Item** `picked_qty` (by `material_request_item`), cap at line `qty` |
| 3. Complete | `complete_mr_dispatch_session`: **submit Pick List** (if draft), then **finalize + submit Stock Entry** with `pick_list` and line `pick_list_item` |

**Turn off:** auto-submit Pick List with `picked_qty = full qty` on create (that bypasses WMS).

### Mobile / central API

- Store `pick_list_no` on dispatch session (from start response).
- Every append sends same `material_request_item` as today.
- Optional: show ERP PL name on UI for supervisors.

### Desktop

- **No local Pick List DB required** for Phase 1.
- Optional ERP monitor: open Pick List URL / report by MR.
- Phase 2: pull open PL list if planners need it on desktop.

### ERP UI (planners)

- **Option A:** Create Pick List from MR in ERP (button on MR), submit PL when plan is fixed; WMS **only updates `picked_qty`** on that PL.
- **Option B:** WMS start creates Draft PL automatically; planner can review in ERP before warehouse completes dispatch.

---

## Phase 2 — Bin / carton on Pick List (optional)

ERP **Pick List Item** has **warehouse**, not WMS bin. Options:

| Option | Detail |
|--------|--------|
| **2a. Aggregate only** | Keep one PL row per MR line; WMS bin/carton stays in WMS ledger + SE remarks / future custom SE line fields |
| **2b. Custom fields** | Add on **Pick List Item**: `custom_wms_location`, `custom_wms_carton` (last scan or table) |
| **2c. Extra PL rows** | `pick_manually = 1`: append PL location rows per bin/carton (heavy; matches ERP “Get Item Locations”) |

Recommend **2a** for pilot; **2b** if ERP reports must show bin.

---

## Phase 3 — Stock Entry from Pick List (ERP-native lines)

On complete, optionally build SE items using ERP helper pattern:

`erpnext.stock.doctype.pick_list.pick_list.create_stock_entry`

Then merge WMS **source bin/carton** onto lines before submit. Ensures `transferred_qty` on PL updates like standard ERP.

---

## API contract (Phase 1 — for mobile/middleware)

### Start

`POST printechs_wms.api.mr_dispatch_session.start_mr_dispatch_session`

Response adds:

```json
{
  "pick_list_no": "STO-PICK-2026-00002",
  "pick_list_docstatus": 0,
  "dispatch_ref": "MR-DSP:..."
}
```

### Append (unchanged + implicit PL update)

Each line must include `material_request_item`. Server increments PL `picked_qty`.

### Pull open Pick Lists (new — optional desktop)

`GET printechs_wms.api.wms_pick_list.get_open_pick_lists_for_mr?material_request=MR-…`

Returns PL header + locations with `qty`, `picked_qty`, `transferred_qty`, `material_request_item`.

---

## What to do with `STO-PICK-2026-00001`

- Created during **server testing / auto-create**, linked to **MR-2026-05038** and **MAT-STE-2026-22014**.
- If not used operationally: **cancel** in ERP or leave as historical.
- New flows should use **Phase 1** so PL reflects **actual WMS scans**.

---

## Configuration (proposed)

| Setting | Default | Meaning |
|---------|---------|---------|
| `auto_create_pick_list` | `1` | Create Draft PL on dispatch start if none |
| `auto_submit_pick_list_on_create` | `0` | **Off** — do not mark full qty picked until WMS complete |
| `sync_picked_qty_on_append` | `1` | Update PL from each carton append |

---

## Related docs

- `doc/MR_STORE_TRANSFER_OPTION1.md` — dispatch session
- `doc/CURSOR_WMS_CLIENT_INTEGRATION.md` — mobile/desktop
- ERP: Material Request → Create Pick List; Pick List → Create Stock Entry

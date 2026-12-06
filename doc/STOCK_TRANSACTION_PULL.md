# Stock transaction pull (WMS API / Desktop)

Locked contract for ERP methods:

- `printechs_wms.api.stock_balance.pull_stock_for_transaction` — whitelisted **`allow_guest=True`**
- `printechs_wms.api.stock_balance.pull_stock_transactions_for_wms`

### Auth (WMS API → ERP)

- **Preferred:** `Authorization: token <erp_api_key>:<erp_api_secret>` (ERP user tied to the key).
- **Alternative:** `X-WMS-Integration-Key: <secret>` (must match **WMS Integration Settings → WMS Inbound API Key**); Guest is elevated for the request.

## Apply rules (WMS)

- `replace: 1` → set posted qty; never add.
- Ignore ERP `reserved_qty` on apply; keep WMS wave reservation.
- Empty `carton` → location-only row.
- `cleared_cartons` with `qty_after: 0` → zero that carton key only.
- Cancel with empty `balances` → no local change; retry on next pull.

### Stock Entry cancel (ERP)

On **Stock Entry** `on_cancel`, ERP runs **`reverse_wms_movements_for_voucher`**: offsetting **WMS Stock Ledger Entry** lines and **WMS Stock Balance** qty (idempotent). Desktop should still **`pull_stock_for_transaction`** (or batch pull with `known_names`) on schedule/manual so local cache matches ERP.

**ERP desk:** Cancel and Amend are **blocked** for WMS-managed Stock Entries (WMS ledger / desktop external ref / remarks). Use **`POST printechs_wms.api.stock_entry_wms_hooks.cancel_stock_entry_from_wms`** from desktop (same API auth as stock pull).

## API 1

POST after STE/PR/SR number exists (WMS API background; not Mobile→ERP).

Returns voucher-scoped `balances` and `cleared_cartons` (qty after post/cancel).

## API 2

Scheduled / Desktop Pull: `known_names` always included; other docs if `posting_date` or `modified` in range.

WMS dedupes `balances` by `(item_code, warehouse, location, carton)` keeping latest `last_txn_datetime`.

## Backup

`pull_stock_balances_for_wms` remains for incremental warehouse sync.

## Desktop Refresh (single item)

See **`doc/DESKTOP_STOCK_REFRESH.md`** — `refresh_item_stock_for_desktop`, GET/PUT `WMS Stock Balance`, `update_wms_reserved_qty`.

## Item WMS drilldown UI

`public/js/item_wms_stock_drilldown.js` supports both ERPNext layouts:

- **New:** Inventory tab → `stock_levels_html` (ItemDashboard).
- **Legacy:** Dashboard tab → stock widget under `frm.dashboard`.

Warehouse clicks use `data-name` when present, else link text (`Main Warehouse - MAATC`).

Item form bin/carton drilldown runs **only for Main Warehouse** (name starts with `Main Warehouse`).

**Reserved / Desktop vs ERP**

- **WMS floor** (location/carton table): `WMS Stock Balance.qty` and `reserved_qty` — same data the desktop syncs; desktop “Item Location Breakdown” shows **balance only** (In/Out are placeholders).
- **ERP Bin** (Stock Levels widget above): ledger `actual_qty` / `reserved_qty` (sales/MR reservations). Not split by carton.
- Stock pull apply uses **replace qty**; it does **not** copy ERP Bin reserved into WMS. WMS reserved stays 0 in ERP until desktop/WMS pushes `reserved_qty` on sync.

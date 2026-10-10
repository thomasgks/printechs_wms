# Desktop — Refresh stock & WMS reserved (ERP contract)

ERP is source of truth for **posted floor qty** in `WMS Stock Balance`. WMS desktop keeps **pick reserved** locally until it writes back to ERP.

## 1. POST — Refresh posted qty

WMS tries in order:

1. `POST /api/method/printechs_wms.api.stock_balance.refresh_item_stock_for_desktop`
2. `POST /api/method/printechs_wms.api.stock_balance.refresh_item_location_breakdown` (alias)
3. `POST /api/method/printechs_wms.api.stock_balance.sync_item_stock_balances` (fallback)

**Headers:** `Authorization: token <key>:<secret>`, `Content-Type: application/json`

**Body:**

```json
{
  "item_code": "305969",
  "warehouse": "Main Warehouse - MAATC",
  "company": "Mohammed Abdullah Almousa Trading Company"
}
```

**Response (`message`):**

- `ok`, `item_code`, `company`, `warehouse`, `total_balance_qty`, `count`
- `source`: `"erp_live"`
- `replace_local_cache`: `true`
- `cleared_cartons`: `[]` (transaction pull may populate elsewhere)
- `rows` — also exposed as `balances`, `location_breakdown`, `carton_stock`

Each row includes: `name`, `item_code`, `warehouse`, `location_id`, `location`, `bin_location`, `carton_id`, `carton`, `qty`, `balance_qty`, `reserved_qty`, `available_qty`, `in_qty`/`out_qty` (0), `last_txn_datetime`.

**Apply rules (WMS client):**

- Replace local **qty** from `qty` / `balance_qty`.
- **`reserved_qty` on refresh is an echo** from ERP `WMS Stock Balance` only (often 0 until WMS PUT/writeback). Do **not** treat ERP Bin `reserved_qty` as floor reserved.
- After a pick, WMS may keep local reserved until dest-carton close; then refresh may show `reserved_qty: 0` for that carton.

Response hints: `apply_qty_with_replace`, `wms_should_preserve_local_reserved_on_qty_apply`, `erp_bin_reserved_not_used`.

## 2. GET — WMS Stock Balance (reserved echo)

`GET /api/resource/WMS%20Stock%20Balance?filters=...&fields=...`

Standard Frappe REST. Document `name` is the hash id (not `WSB-...`).

**Fields on DocType:** `name`, `item_code`, `warehouse`, `location` (Link), `carton`, `qty`, `reserved_qty`.

**REST aliases** (via `as_dict`): `bin_location`, `location_id`, `carton_id` — same strings desktop uses for keys.

Example filters:

```json
[["item_code","=","305969"]]
```

## 3. PUT / POST — write reserved after pick

**Option A — REST PUT (supported):**

`PUT /api/resource/WMS%20Stock%20Balance/<name>`

```json
{ "reserved_qty": 1 }
```

API user needs **write** on WMS Stock Balance (`Stock User` / `Stock Manager` roles included).

**Option B — dedicated POST:**

`POST /api/method/printechs_wms.api.stock_balance.update_wms_reserved_qty`

```json
{
  "name": "<hash from GET>",
  "reserved_qty": 1
}
```

Or match without `name`:

```json
{
  "item_code": "305969",
  "warehouse": "Main Warehouse - MAATC",
  "company": "Mohammed Abdullah Almousa Trading Company",
  "location_id": "L008-OWSHEL-003C",
  "carton_id": "CNWH65515",
  "reserved_qty": 1
}
```

Does not change `qty`. After dest-carton close, set `reserved_qty` to `0` (PUT or POST).

### Carton close — clear reserved (required)

**Refresh alone does not clear ERP `reserved_qty`.** On carton close, WMS must either:

1. **POST** `printechs_wms.api.stock_balance.release_wms_reserved_on_carton_close`

```json
{
  "item_code": "310260",
  "warehouse": "Main Warehouse - MAATC",
  "company": "Mohammed Abdullah Almousa Trading Company",
  "location_id": "L023-OWSHEL-035C",
  "carton_id": "CNWH46559",
  "refresh_item": 1
}
```

2. Or **POST refresh** with `release_cartons` (same keys per row) so reserved is zeroed **before** the refresh response:

```json
{
  "item_code": "310260",
  "warehouse": "Main Warehouse - MAATC",
  "company": "Mohammed Abdullah Almousa Trading Company",
  "release_cartons": [
    {
      "item_code": "310260",
      "location_id": "L023-OWSHEL-035C",
      "carton_id": "CNWH46559"
    }
  ]
}
```

3. Or **PUT** / `update_wms_reserved_qty` with `"reserved_qty": 0` for that row.

**Bulk POST:** `bulk_update_wms_reserved_qty` with `{ "updates": [ {"name": "...", "reserved_qty": 1} ] }`.

**Snapshot sync:** `offline_sync` carton_stock without `reserved_qty` no longer clears ERP reserved (qty-only sync preserves pick holds).

Scheduled catch-up (desktop): see **`doc/DESKTOP_ERP_SYNC_SCHEDULE.md`**.

## Backend confirmation checklist

| Item | Status |
|------|--------|
| `refresh_item_stock_for_desktop` live | Yes — `printechs_wms.api.stock_balance` |
| JSON body above accepted | Yes |
| GET returns `name`, location/carton, `qty`, `reserved_qty` | Yes (+ aliases in JSON) |
| PUT `reserved_qty` allowed | Yes (with write permission) |
| POST `update_wms_reserved_qty` | Yes (alternative) |
| ERP Bin reserved in this flow | **No** — only `WMS Stock Balance.reserved_qty` |

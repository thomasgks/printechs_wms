# Perf test — Material Request (bench)

Two bench scripts for WMS desktop/mobile load tests using **real carton stock** on Main Warehouse.

## 1. List pickable items

Finds items with **WMS Stock Balance** (carton lines) and **ERP Bin** qty on the source warehouse.

```bash
bench --site SITE execute printechs_wms.bench_scripts.list_pickable_items_for_perf_mr.execute \
  --kwargs '{
    "company": "Mohammed Abdullah Almousa Trading Company",
    "from_warehouse": "Main Warehouse - MAATC",
    "limit": 100,
    "require_carton": 1,
    "require_erp_bin": 1
  }'
```

Optional filter:

```bash
--kwargs '{"item_codes": "305969,310260,287732", "limit": 50}'
```

Item codes only (for scripting):

```bash
--kwargs '{"limit": 100, "output_json": 1}'
```

## 2. Create submitted Material Transfer MR

```bash
bench --site SITE execute printechs_wms.bench_scripts.create_perf_material_request.execute \
  --kwargs '{
    "company": "Mohammed Abdullah Almousa Trading Company",
    "from_warehouse": "Main Warehouse - MAATC",
    "to_warehouse": "011 - Hail - Almoosa - MAATC",
    "limit": 100,
    "qty_per_line": 1,
    "submit": 1
  }'
```

With explicit items:

```bash
--kwargs '{
  "item_codes": "305969,310260,287732",
  "to_warehouse": "011 - Hail - Almoosa - MAATC",
  "from_warehouse": "Main Warehouse - MAATC",
  "submit": 1
}'
```

Optional Draft Pick List (ERP):

```bash
--kwargs '{..., "create_pick_list": 1}'
```

## Parameters

| Param | Script | Meaning |
|-------|--------|---------|
| `item_codes` | both | Comma list or JSON array; empty = auto-discover |
| `limit` | both | Max items (default 100) |
| `from_warehouse` | both | Main (WMS floor source) |
| `to_warehouse` | create | Store / target warehouse (**required** on create) |
| `qty_per_line` | create | MR line qty (default 1) |
| `submit` | create | 1 = submitted MR (default) |
| `require_carton` | both | WMS lines must have carton |
| `require_erp_bin` | both | ERP Bin must cover qty |

## Notes

- MR type is **Material Transfer** (`set_from_warehouse` → `set_warehouse`).
- WMS picks **carton/location** from floor at scan time; this script ensures **items and qty** exist on ERP WMS balance + Bin.
- Clean up test MRs in ERP when finished (cancel may be blocked for WMS-linked STE later; MR cancel rules follow ERP).

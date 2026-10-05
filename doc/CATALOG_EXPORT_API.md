# WMS catalog zip export (Desktop bulk import)

## API

| Action | Method |
|--------|--------|
| Start export | `POST printechs_wms.api.catalog.generate_catalog_export` |
| Poll status | `GET/POST printechs_wms.api.catalog.get_catalog_export_status` |

### Parameters

| Param | Description |
|-------|-------------|
| `company` | Company name (filters WMS Stock Balance) |
| `warehouse` | ERP warehouse name (e.g. `Main Warehouse - MAATC`) |
| `background` | `1` (default) enqueue long job; `0` run sync |

When `status=ready`, response includes `file_url` — download the zip.

### Zip contents

| File | Content |
|------|---------|
| `manifest.json` | Export metadata and counts |
| `item_groups.json` | Item Group tree |
| `items.jsonl` | Items with SOH in WMS (qty > 0 at bin/carton) |
| `stock.jsonl` | Rows: item, qty, warehouse, location, carton |

Stock rows require a **WMS bin location**; ERP-only Bin fallback is used only if WMS Stock Balance doctype is missing.

## CLI (no HTTP)

```bash
bench --site moosa.local execute printechs_wms.api.catalog.export_catalog_bundle_cli \
  --kwargs "{'company': 'Mohammed Abdullah Almousa Trading Company', 'warehouse': 'Main Warehouse - MAATC'}"
```

## Desktop flow

1. Call `generate_catalog_export` with company + warehouse.
2. Poll `get_catalog_export_status` until `status` is `ready` or `failed`.
3. Download `file_url` and bulk-import the four files locally.

# Transfer-carton dispatch — `pick_lines` (recommended)

When posting **Material Request** dispatch via `create_stock_entry_from_transfer_carton` with `transfer_carton_id`:

- **`items`**: one row per SKU (Stock Entry totals) — **required** unless `pick_lines` alone is sent (then STE qty is aggregated from picks).
- **`pick_lines`**: one row per **floor pick** (location + source carton + qty) — **strongly recommended**; without it, legacy dispatch may work but WMS cartons can be wrong.

Full example JSON: [`examples/transfer_carton_dispatch_payload.json`](examples/transfer_carton_dispatch_payload.json)

## Why

- **`items`**: one row per SKU (qty = STE line) — ERP accounting.
- **`pick_lines`**: many rows per SKU possible — WMS floor / carton ledger.

Without `pick_lines`, the server cannot know picks like `232362` **1 + 2 + 2** from three cartons and may post the full qty from a single carton.

## Payload (minimal)

```json
{
  "company": "...",
  "material_request": "MR-2026-05104",
  "transfer_carton_id": "TC-WV-002-1792913021466",
  "from_warehouse": "Main Warehouse - MAATC",
  "to_warehouse": "Goods In Transit - MAATC",
  "items": [
    { "item_code": "232362", "qty": 5 }
  ],
  "pick_lines": [
    {
      "item_code": "232362",
      "qty": 1,
      "source_location": "L017-OWPALT-024A",
      "source_carton": "CNWH51363"
    },
    {
      "item_code": "232362",
      "qty": 2,
      "source_location": "L017-OWPALT-024A",
      "source_carton": "CNWH62401"
    },
    {
      "item_code": "232362",
      "qty": 2,
      "source_location": "L017-OWPALT-039B",
      "source_carton": "CNWH65812"
    }
  ]
}
```

Accepted aliases:

- Location: `source_location`, `bin_location`, `from_bin`, `location`
- Carton: `source_carton`, `carton_id`, `carton`
- Pick list keys: `pick_lines` (preferred), `packed_lines`, `wms_pick_lines`, `floor_pick_lines`

## Validation

- Sum of `pick_lines` qty **per item_code** must equal `items` qty for that SKU.
- Every pick line must have location + carton (no auto warehouse pick).

## API version

`create_stock_entry_from_transfer_carton` returns `version: desktop_stock_entry_v5_pick_lines` when this app build is deployed.

## Desktop action

On wave / transfer-carton **complete**, send the same rows shown in the picker task list (**By line**), including **source carton**, in `pick_lines`. Keep `items` as the SKU summary for the Stock Entry.

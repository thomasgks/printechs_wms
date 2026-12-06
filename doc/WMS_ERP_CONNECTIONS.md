# WMS ↔ ERP Connections (Purchase Receipt, ASN, Transfer Order, Stock Entry)

ERPNext **Connections** tab uses **Link** fields. After migrate, linked documents appear when fields are populated.

## Custom fields (Printechs WMS fixtures)

| DocType | Field | Points to |
|---------|--------|-----------|
| Purchase Receipt | `custom_wms_asn` | WMS ASN |
| Stock Entry | `custom_wms_asn` | WMS ASN |
| Stock Entry | `custom_wms_transfer_order` | WMS Transfer Order |
| Stock Entry | `custom_wms_purchase_receipt` | Purchase Receipt (optional payload) |

**WMS ASN** already has `purchase_receipt` → Purchase Receipt. **WMS Transfer Order** has `asn` → WMS ASN.

## What gets set automatically

| API | Links set |
|-----|-----------|
| Grouped / partial / full ASN → PR | PR `custom_wms_asn`; ASN `purchase_receipt` (partial/full always; grouped when empty on ASN) |
| `create_stock_entry_from_transfer_carton` | SE `custom_wms_asn`, `custom_wms_transfer_order` from payload (`asn_no`, `transfer_order`) |
| `create_material_transfer_add_to_transit` | Same from payload |
| `end_transit_create_receipt` | Receipt SE copies links from in-transit SE |

Mobile/desktop payloads should include **`asn_no`** (WMS ASN name) and **`transfer_order`** (WMS-TO name) on transfer Stock Entries when known.

## Connections tab (desk UI)

| DocType | Tab | Dashboard links (WMS group) | Link fields on tab |
|---------|-----|----------------------------|---------------------|
| **WMS ASN** | **Connections** (`show_dashboard`) | Purchase Receipt, Transfer Order, Stock Entry, Receiving Batch | **Primary Purchase Receipt** |
| **WMS Transfer Order** | **Connections** | WMS ASN, Stock Entry | (Shipment link stays on **Details** → `asn`) |
| **Purchase Receipt** | ERP **Connections** | + reverse links via `custom_wms_asn` | **WMS ASN** (`custom_wms_asn`) |
| **Stock Entry** | ERP **Connections** | + reverse links | **WMS ASN**, **Transfer Order**, **Purchase Receipt** |

WMS dashboard buttons move off the Details tab when **`show_dashboard: 1`** is set on the Connections tab break.

## Backfill

Patch `backfill_wms_erp_connection_links` sets `custom_wms_asn` on PRs from receiving batches and ASN header, and copies SE links onto receipt Stock Entries where missing.

## Deploy

```bash
bench --site <site> migrate
bench clear-cache
bench restart
```

Custom fields are created by patch `ensure_wms_erp_connection_custom_fields` (does not require fixture sync).

### Migrate fails at “Syncing fixtures…” (Developer Mode)

If migrate stops with `CannotCreateStandardDoctypeError` / **Not in Developer Mode**, another app’s `fixtures/doctype.json` (e.g. **lcv**) is the usual cause — **printechs_wms patches may already have run**.

Finish WMS connection fields manually:

```bash
bench --site <site> execute printechs_wms.patches.ensure_wms_erp_connection_custom_fields.execute
bench --site <site> execute printechs_wms.patches.backfill_wms_erp_connection_links.execute
bench clear-cache
```

Optional: enable `"developer_mode": 1` in `site_config.json` only for migrate, or remove/repair non-custom DocType rows in that app’s fixture.

If custom fields already existed on site with different names, align with fixtures or map in Customize Form.

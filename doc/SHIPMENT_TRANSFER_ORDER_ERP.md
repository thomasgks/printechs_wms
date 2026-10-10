# Shipment & Transfer Order (ERPNext UI)

**Status: locked (2026-04-10)** — ERP form/validation/UI only. Do not change desktop/mobile contract without explicit approval.

ERP-only behaviour; **desktop/mobile `wms_sync` APIs are unchanged**.

## API boundary (do not break)

| Area | Files | Desktop / mobile |
|------|--------|-------------------|
| ASN & TO lists/detail/push | `api/wms_sync.py` | **Unchanged** — no edits for this feature |
| TO Excel import | `api/transfer_order_import.py` | **Unchanged** — same method, args, response |
| ASN Excel import | `api/asn_import.py` | Same `@frappe.whitelist` signature; only maps Excel `asn_title` → doc field `shipment_number` |
| ERP matrix UI only | `api/transfer_order_erp_ui.py` | **Not used** by WMS desktop/mobile |
| Submit validation | `api/transfer_order_validation.py`, `api/wms_asn_validation.py` | Server-side on ERP save/submit only; does not alter sync payloads |

Child table **WMS Transfer Order Item** fields (`item_code`, `store`, `allocated_qty`, `remarks`, …) are unchanged for sync.

## Locked UI files

- `public/js/wms_transfer_order.js` — matrix opens via **View → Showroom matrix** dialog only
- `public/css/wms_transfer_order.css`
- Doctype controllers: `wms_asn.py`, `wms_transfer_order.py`

## WMS ASN (Shipment)

- **Shipment Number** field (`shipment_number`); label replaces user-facing “ASN Number”.
- **Supplier Code** auto-filled from Supplier on validate.
- **Unique key:** `supplier_code` + `shipment_number`, or `supplier_code` + `purchase_order` when no shipment number.
- Submit requires supplier and (shipment number **or** PO).

## WMS Transfer Order

- Link field `asn` is labelled **Shipment Number** (still links to `WMS ASN` doc `name`).
- **One TO per Shipment** (no second non-cancelled TO).
- Submit requires linked Shipment **submitted**.
- All Shipment items must appear on TO; no extra items.
- Per item: **sum(showroom `allocated_qty`) ≤ Shipment `shipped_qty`**; over-allocation blocks submit.
- **Putaway** = Shipment qty − showroom sum (matrix column only, not stored).

## Form actions

- **Load from Shipment** — all items, showroom qty 0 (after stores known from prior import/lines).
- **Distribute evenly** — split shipment qty across showroom columns.
- Horizontal matrix on **Showroom allocation** section.

## Excel

- Import column names unchanged; template **labels** may say Shipment Number.
- `asn_title` / `shipment_number` in ASN Excel maps to `shipment_number` on import.

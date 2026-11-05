# Shipment & Transfer Order (ERPNext UI)

**Status: locked (2026-04-10)** — ERP form/validation/UI only. Do not change desktop/mobile contract without explicit approval.

**Business policy (2026-11-01):** [TO_ASN_ONE_TO_POLICY.md](./TO_ASN_ONE_TO_POLICY.md) — one TO per ASN, `to_title` = Shipment Number, re-import updates by ASN, TO submit only after ASN submitted, desktop must not duplicate TOs.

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

## Showroom matrix — edit qty in the grid

1. Open **WMS Transfer Order** (must be **Draft**, Shipment linked).
2. **View → Showroom matrix**.
3. **Yellow showroom columns**: click the number box, enter qty, **Tab** or click away (saves automatically). **Enter** saves and moves to the next cell.
4. **Ship** and **Putaway** columns are read-only.
5. Optional: **Distribute evenly** in the dialog (draft only).
6. After **Submit**, the matrix is view-only.

Run **`bench build --app printechs_wms`** (or site build) after JS/CSS changes so browsers load new assets.

## Form actions

- **Load from Shipment** — all items, showroom qty 0 (after stores known from prior import/lines).
- **Distribute evenly** — split shipment qty across showroom columns.
- Horizontal matrix on **Showroom allocation** section.

## Excel

- Import column names unchanged; template **labels** may say Shipment Number.
- `asn_title` / `shipment_number` in ASN Excel maps to `shipment_number` on import.

### WMS ASN Excel — `name` column

| Excel `name` | ERP document **name** |
|--------------|------------------------|
| **Filled** (e.g. `WMS-ASN-EXT-000022`) | Uses that value |
| **Blank** | Uses **`shipment_number`** (e.g. `ASN-01112026`) |
| **Blank** and no shipment_number | **`ASN-MMDDYYYY`** from **posting_date** (e.g. `ASN-11012026` for 11/1/2026) |

**WMS ASN Item** `parent` may equal **name**, **shipment_number**, or the resolved doc name. Delete placeholder rows (`.` only) — they are ignored.

**Naming series (default):** `WMS-ASN-EXT-.#####` (legacy `ASN-.####` still available). Excel **name** / **shipment_number** becomes the document id after import (rename). **Shipment Number** field stores values like `ASN-01112026` when provided.

After **Import from Excel**, the form returns to the **WMS ASN list** automatically.

### Transfer Order Excel — naming

| Field | Rule |
|-------|------|
| **asn** | WMS ASN **name** (`WMS-ASN-EXT-…`) **or** **shipment_number** (`ASN-01112026`) — import resolves to the link |
| **to_title** | If blank: same as shipment **shipment_number** when ASN is linked; else **`MMDDYY-NNNN`** (e.g. `110126-0001`) |
| **Item parent (col A)** | Must match **to_title** (or header **name**) — use the shipment number when that is the title |

Avoid separate ids like `TO-EXT-00009` unless you set them explicitly in **to_title**; default aligns desktop/ERP with the ASN shipment number.

# ASN grouped Purchase Receipt (WMS Complete Batch)

## Endpoint

`POST printechs_wms.api.asn_to_purchase_receipt.receive_asn_and_create_purchase_receipt`

## When grouped mode applies

- `mode: "grouped"`, or
- `pr_group_policy: "batch"`

WMS inbound confirm should send this shape (one PR per receiving batch):

```json
{
  "asn_no": "ASN-0008",
  "warehouse": "Main Warehouse - MAATC",
  "mode": "grouped",
  "pr_group_policy": "batch",
  "wms_batch_id": "RB-MVWKHV7G-ROEZSS",
  "update_asn": 0,
  "make_pr": 1,
  "lines": [
    {
      "item_code": "232381",
      "carton_id": "SO26052700083#064",
      "received_qty": 10,
      "pr_group_key": "RB-MVWKHV7G-ROEZSS"
    }
  ]
}
```

## ERP behaviour

- **`asn_no`** must be the WMS ASN document name. Shipment from ASN **`shipment_number`** is applied only when safe: **Link** fields (e.g. `custom_shipment_no` → Shipment Master) are set **only if** that Shipment Master name exists; otherwise PR create still succeeds (no `LinkValidationError` for `ASN-01112026`). Mobile does not send shipment id separately.
- Lines are grouped by `pr_group_key` (fallback: header `wms_batch_id`).
- Each group gets at most one Purchase Receipt tagged `WMS-BATCH:<pr_group_key>` (remarks and optional custom fields).
- **Does not** append to the ASN header `purchase_receipt` or merge into an unrelated submitted PR.
- Idempotent retry: if a PR with that tag already exists, it is returned (submitted PR must already contain the requested lines or `ok: false`).
- `make_pr: 1` creates the PR. By default it is **submitted** (`submit` / `submit_pr` default **1** → status **To Bill**). Send **`submit: 0`** for **Draft** (manager submits in desk), same idea as partial batch PR.
- **Title** on the PR list: if WMS does not send `title`, ERP sets **`{supplier} — {ASN shipment_number}`** (e.g. `AMY — ASN-04112026`), or supplier only.
- `mode: increment` on this endpoint is **rejected** (use grouped).

## Response (WMS worker)

Frappe wraps the return value in HTTP **`message`**. Read PR name from **any** of (same value):

- `message.purchase_receipt_no`
- `message.purchase_receipt_name`
- `message.purchase_receipt`
- `message.message.purchase_receipt_no` (nested duplicate)

**Do not treat `ok: false` as “no PR”** if `purchase_receipt_no` is present (legacy hardening used `ok: false` for line mismatch). Current ERP keeps **`ok: true` whenever a PR document was created**, and puts issues in **`warning`** / **`submit_error`**.

```json
{
  "ok": true,
  "purchase_receipt": "MAT-PRE-2026-00086",
  "purchase_receipt_no": "MAT-PRE-2026-00086",
  "purchase_receipt_name": "MAT-PRE-2026-00086",
  "purchase_receipts": ["MAT-PRE-2026-00086"],
  "submitted": true,
  "mode": "grouped",
  "message": {
    "purchase_receipt_no": "MAT-PRE-2026-00086",
    "mode": "grouped"
  }
}
```

If **`submitted`: false** and **`warning`** mentions submit failed, a **Draft** PR still exists — use the returned name; fix ERP validation (e.g. Shipment Master link) and submit in desk.

## Deploy

```bash
bench --site <site> migrate
bench clear-cache
bench restart
```

## Ops: retry batch RB-MVWKHV7G-ROEZSS

After WMS API + ERP deploy, `POST /api/receiving-batches/RB-MVWKHV7G-ROEZSS/retry` with WMS JWT — expect a **new** MAT-PRE, not lines on MAT-PRE-2026-00085.

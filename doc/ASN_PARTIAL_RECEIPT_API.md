# ASN partial receipt (mobile → ERP)

## Flow

1. **Per carton:** `POST printechs_wms.api.asn_receiving.update_asn_received_qty` (unchanged).
2. **End of batch:** `POST printechs_wms.api.asn_partial_purchase_receipt.create_partial_purchase_receipt_from_batch`
   - Creates **Draft** Purchase Receipt (`docstatus = 0`).
   - Manager submits PR in ERPNext (stock ledger updates on submit).
3. **Idempotency:** Send the same `batch_ref` on retry; ERP returns the existing PR.

## Partial batch payload example

```json
{
  "asn_no": "ASN-2026-00001",
  "batch_ref": "550e8400-e29b-41d4-a716-446655440000",
  "warehouse": "Main Warehouse - MAATC",
  "group_items": 1,
  "lines": [
    { "row_name": "abc123hash", "qty": 12 },
    { "item_code": "108226", "carton_id": "CTN-001", "qty": 6 }
  ]
}
```

## List batches for an ASN

`GET/POST printechs_wms.api.asn_partial_purchase_receipt.get_partial_batches_for_asn?asn_no=...`

## Shipment on Purchase Receipt

From **`asn_no`**, ERP sets PR shipment from **WMS ASN → `shipment_number`** (same helper as grouped PR). No shipment field in the batch payload.

## Posted quantity

- **WMS ASN Item:** `received_qty` (mobile scans), `posted_qty` (updated when PR is **submitted**).
- Each batch is stored in **WMS ASN Receiving Batch** with line-level ASN row references.

## Legacy API

`receive_asn_and_create_purchase_receipt` remains for full-ASN single PR; prefer partial batch API for mobile workflows.

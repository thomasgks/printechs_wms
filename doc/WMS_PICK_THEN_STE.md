# Preferred: WMS pick first, Stock Entry later (ERP Pick List optional)

## Recommendation

| Topic | Choice |
|-------|--------|
| **Default** | **WMS owns picking** — bin + carton scans in mobile/middleware. **ERP Pick List not required.** |
| **ERP Pick List** | Standard ERPNext document (`STO-PICK-…`). Use only when planners create it from MR **or** you enable `wms_use_erp_pick_list`. |
| **Stock Entry (STE)** | Created as **Draft** while picking; **submitted only** when user taps **Complete transfer**. |

This matches: **scan one-by-one → STE later**.

---

## Flow (default — no ERP Pick List)

```text
Material Request (submitted, synced to mobile)
        ↓
WMS dispatch session (dispatch_ref in middleware)
        ↓
Scan 1, Scan 2, … (middleware DB: item, qty, bin, source carton, dest carton)
        ↓  optional: group into “carton complete” batches
append_mr_dispatch_carton (ERP Draft STE grows; WMS ledger moves)
        ↓
complete_mr_dispatch_session → submit STE (MR updated, in-transit)
```

**ERP Pick List field on STE:** empty — **normal** for this mode.

---

## Scan one-by-one (mobile / middleware)

ERP does **not** need one API call per scan. Recommended split:

| Layer | Responsibility |
|-------|------------------|
| **Middleware / mobile** | Store **each scan** locally (`dispatch_ref`, `material_request_item`, qty, bin, carton). Show pending vs MR line. |
| **Carton complete** (or batch) | Send **`append_mr_dispatch_carton`** with **aggregated lines** for that carton (same as today). |
| **Complete dispatch** | **`complete_mr_dispatch_session`** → submit **one STE** per session. |

So: **many scans in WMS**, **few ERP posts** (append per carton + one submit).

Optional later: `append_mr_dispatch_pick_line` for per-scan ERP Draft STE (heavier; not required for pilot).

---

## When to use ERP Pick List (optional)

Enable if planners work in ERP and want **picked_qty** on **`STO-PICK-…`**:

1. MR → **Create Pick List** in ERPNext (submitted or draft).
2. Mobile start with `"pick_list": "STO-PICK-…"` **or** site config `wms_use_erp_pick_list = 1` in `site_config.json`.
3. On each **append**, ERP updates **Draft PL `picked_qty`**.
4. On **complete**, submit PL then submit STE.

```json
// site_config.json (only if you want auto ERP PL)
"wms_use_erp_pick_list": 0
```

Default **0** = WMS-only picks.

---

## What ERP still updates without Pick List

| ERP | Updated when |
|-----|----------------|
| **Material Request** | On **STE submit** (Completed Qty / status) |
| **WMS Stock Balance** | On **append** (bin/carton transfer out) |
| **Stock Entry** | Draft on append; ledger on **submit** |
| **Pick List** | Only if optional path enabled |

---

## Summary for your question

- **Yes**, ERP Pick List is **ERPNext default** — we do **not** require it for WMS.
- **Prefer WMS under the hood** for scan-by-scan; **STE later** on complete.
- **Integrate PL only** when the business uses ERP picking paperwork; otherwise ignore empty Pick List on STE.

See also: `doc/WMS_ERP_PICK_LIST_INTEGRATION.md`, `doc/MR_STORE_TRANSFER_OPTION1.md`.

# Mobile — Cycle count Adhoc Add (+qty)

## When to use

| Mode | Mobile label | `count_mode` in sync |
|------|----------------|----------------------|
| Full recount | Reconciliation | `reconciliation` (default) |
| Found extra in known carton | **Adhoc add** | `adhoc_add` |

**Adhoc add** adds qty to the **current WMS carton** on post. It does **not** clear other cartons for the item (unlike reconciliation).

---

## 1) Read current carton qty (online)

```
GET/POST printechs_wms.api.cycle_count_batch.get_cycle_count_carton_balance
```

| Param | Example |
|-------|---------|
| `item_code` | `279365` |
| `warehouse` | `Main Warehouse - MAATC` |
| `bin_location` | `L009-OWSHEL-042F` |
| `carton_id` | `CNWH61232` |

Response: `wms_qty`, `erp_available`

Show on screen: **Current in carton: {wms_qty}** → user enters **Add: 1**

---

## 2) Push task (online or offline queue)

```
POST printechs_wms.api.cycle_count_batch.sync_task_capture_only
```

```json
{
  "task": {
    "company": "Mohammed Abdullah Almousa Trading Company",
    "warehouse_code": "WH-MAIN",
    "external_ref": "uuid-session-001",
    "count_mode": "adhoc_add",
    "status": "Completed"
  },
  "lines": [
    {
      "item_code": "279365",
      "bin_location": "L009-OWSHEL-042F",
      "carton_id": "CNWH61232",
      "qty_add": 1
    }
  ]
}
```

Aliases for add qty: `qty_add`, `add_qty`, `increment_qty`, or `counted_qty` with the same meaning in adhoc mode.

**Absolute total in adhoc** (rare): set `count_as_total: 1` and send full `counted_qty`.

Response includes `adhoc_qty_rule` text.

---

## 3) ERP desk

1. **Load Actual Stock Preview** on the batch  
2. **Confirm & Post Batch**  
3. WMS carton becomes `wms_qty + qty_add`; SR only if warehouse total ≠ Bin.

---

## Mobile UI (minimum)

1. Count type: **Reconciliation** | **Adhoc add**  
2. Scan item / bin / carton  
3. If **Adhoc add**: call `get_cycle_count_carton_balance`, show current, field **Add qty**  
4. Sync with `count_mode: adhoc_add`
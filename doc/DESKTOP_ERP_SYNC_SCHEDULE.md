# Desktop scheduler — ERP stock sync runbook

Use this on the **WMS desktop / WMS API scheduler** (not ERP `bench schedule`). ERP is called outbound only.

Replace placeholders:

| Placeholder | Example (Dammam) |
|-------------|------------------|
| `{ERP_BASE}` | `https://printechsdammam.dyndns.org:88` |
| `{COMPANY}` | `Mohammed Abdullah Almousa Trading Company` |
| `{MAIN_WH}` | `Main Warehouse - MAATC` |
| `{API_KEY}` | ERP **Settings → User → API Access** key |
| `{API_SECRET}` | API secret |

All `{ERP_BASE}` URLs below assume Frappe site root (no `/desk`).

---

## Headers (every call)

```http
Authorization: token {API_KEY}:{API_SECRET}
Content-Type: application/json
Accept: application/json
```

Optional (only if you use integration key instead of token on some jobs):

```http
X-WMS-Integration-Key: <value from ERP WMS Integration Settings → WMS Inbound API Key>
```

**API user on ERP:** must read Stock Entry / Purchase Receipt / Stock Reconciliation / WMS Stock Balance; **write** on WMS Stock Balance for reserved PUT/POST.

---

## Job 1 — Posted qty catch-up (required)

**Purpose:** Fix floor **qty** when API 1 after STE/PR/SR failed or was delayed.

**Method:** POST  
**URL:**

```text
{ERP_BASE}/api/method/printechs_wms.api.stock_balance.pull_stock_transactions_for_wms
```

**Schedule:** every **30 minutes** (business hours); optional **every 2 hours** off-hours.

**Body (adjust dates daily or use rolling window):**

```json
{
  "company": "{COMPANY}",
  "from_date": "2026-10-01",
  "to_date": "2026-10-07",
  "doctypes": ["Stock Entry", "Purchase Receipt", "Stock Reconciliation"],
  "known_names": [],
  "include_cancelled": 1,
  "include_submitted": 1,
  "replace": 1,
  "page_size": 200,
  "start": 0
}
```

**Desktop logic:**

1. Maintain a local list **`known_names`** (STE/PR/SR names) from your outbound post queue; always send them on every run (even outside date range).
2. Set **`from_date` / `to_date`** to a rolling window (e.g. today − 7 days … today).
3. Loop while response has **`has_more: 1`**: call again with **`start: next_start`** from response.
4. Apply each page:
   - **`balances`**: dedupe by `(item_code, warehouse, location, carton)`; keep latest **`last_txn_datetime`**; apply **`replace: 1`** → set local qty (do not add).
   - **`cleared_cartons`**: zero that carton key only when **`qty_after: 0`**.
5. **Do not** overwrite local pick **reserved** from this response (ERP rows may echo old reserved; your pick state is local until you write back).

**Single voucher retry (API 1):**

```text
POST {ERP_BASE}/api/method/printechs_wms.api.stock_balance.pull_stock_for_transaction
```

```json
{
  "company": "{COMPANY}",
  "doctype": "Stock Entry",
  "name": "MAT-STE-2026-22018",
  "replace": 1
}
```

Use immediately after you know ERP posted a doc name; scheduler Job 1 is the batch safety net.

---

## Job 2 — Stale ERP reserved cleanup (recommended safety net)

**Purpose:** Clear **`WMS Stock Balance.reserved_qty`** on ERP when desktop missed **carton close** release.

**Rule (run on WMS only):** For each local row where ERP reserved &gt; 0 (from GET below), release **only if** WMS says:

- no active pick/wave on that `(item_code, location_id, carton_id)`, **and**
- source carton is **closed** (your WMS status — not ERP).

**Never** zero all ERP reserved on a timer without this check.

### Step 2a — List ERP rows with reserved

**Method:** GET  
**URL (encode spaces):**

```text
{ERP_BASE}/api/resource/WMS%20Stock%20Balance?filters=[["warehouse","=","{MAIN_WH}"],["reserved_qty",">",0]]&fields=["name","item_code","warehouse","location","carton","qty","reserved_qty"]&limit_page_length=500
```

Paginate with `limit_start=0,500,1000,...` if needed.

### Step 2b — Release one row (when WMS rules pass)

**Method:** POST  
**URL:**

```text
{ERP_BASE}/api/method/printechs_wms.api.stock_balance.release_wms_reserved_on_carton_close
```

```json
{
  "item_code": "310260",
  "warehouse": "{MAIN_WH}",
  "company": "{COMPANY}",
  "location_id": "L023-OWSHEL-035C",
  "carton_id": "CNWH46559",
  "refresh_item": 0
}
```

Use **`location_id`** = ERP `location` link name (same as bin id in UI).  
Set **`refresh_item": 1`** only if you also refresh that item’s local cache in the same job.

**Alternative (batch release + refresh one item):**

```text
POST {ERP_BASE}/api/method/printechs_wms.api.stock_balance.refresh_item_stock_for_desktop
```

```json
{
  "item_code": "310260",
  "warehouse": "{MAIN_WH}",
  "company": "{COMPANY}",
  "release_cartons": [
    {
      "item_code": "310260",
      "location_id": "L023-OWSHEL-035C",
      "carton_id": "CNWH46559"
    }
  ]
}
```

**Bulk reserved only (no qty refresh):**

```text
POST {ERP_BASE}/api/method/printechs_wms.api.stock_balance.bulk_update_wms_reserved_qty
```

```json
{
  "updates": [
    { "name": "1852efcf00", "reserved_qty": 0 }
  ]
}
```

**Schedule Job 2:** **once per night** (e.g. 02:00) or **every 4 hours** if you have many stuck reserved issues. Keep **Job 1** more frequent than Job 2.

---

## Job 3 — Incremental WMS Stock Balance pull (optional backup)

**Purpose:** Full **ERP mirror** of `WMS Stock Balance` for Main WH when you do not rely only on transaction pull.

**Method:** POST  
**URL:**

```text
{ERP_BASE}/api/method/printechs_wms.api.stock_balance.pull_stock_balances_for_wms
```

```json
{
  "company": "{COMPANY}",
  "warehouse": "{MAIN_WH}",
  "last_txn_after": "2026-10-07 00:00:00",
  "include_zero": 0,
  "limit": 5000,
  "offset": 0
}
```

**Schedule:** **daily** after hours, or **weekly** if Job 1 runs reliably.

**Desktop logic:**

1. Store cursor **`last_txn_after`** from last row’s **`last_txn_datetime`** (or **`next_last_txn_after`** in response if present).
2. Paginate while **`has_more`**.
3. Apply **qty** with replace; if payload omits **`reserved_qty`**, keep local reserved (ERP snapshot sync does not wipe reserved on ERP anymore — when **pushing to ERP**, only send **`reserved_qty`** when intentionally updating).

---

## Job 4 — Manual / on-demand item refresh (UI parity)

**Purpose:** One SKU — match ERP Item drilldown totals.

**URL:**

```text
POST {ERP_BASE}/api/method/printechs_wms.api.stock_balance.refresh_item_stock_for_desktop
```

Same body as Job 2 refresh example **without** `release_cartons` unless closing cartons.

Not suitable as a global schedule (too many items). Use after cycle count post or user “Refresh stock” button.

---

## Event-driven (must keep — not replaceable by schedule alone)

| Event | ERP call |
|--------|-----------|
| After pick start / reserve | `update_wms_reserved_qty` or PUT `WMS Stock Balance` with `reserved_qty` &gt; 0 |
| **Carton close** | **`release_wms_reserved_on_carton_close`** or refresh with **`release_cartons`** |
| After STE/PR/SR posted | **`pull_stock_for_transaction`** (background, within ~1 min) |
| **Cancel WMS Stock Entry** | **`POST …/cancel_stock_entry_from_wms`** (ERP desk Cancel/Amend is blocked) |
| Desktop “Pull from ERP” button | Job 1 + optional Job 3 |

### Cancel WMS Stock Entry (desktop only)

```text
POST {ERP_BASE}/api/method/printechs_wms.api.stock_entry_wms_hooks.cancel_stock_entry_from_wms
```

```json
{ "stock_entry_name": "MAT-STE-2026-22028" }
```

Same **Authorization** as other WMS→ERP calls. ERP cancels the STE, reverses WMS floor qty, then desktop should **pull** that voucher.

Scheduler **supplements** these; it does not remove carton-close release.

---

## Suggested schedule summary

| Job | Frequency | Priority |
|-----|-----------|----------|
| 1 `pull_stock_transactions_for_wms` | Every 30 min | **Required** |
| 2 Reserved reconcile (WMS-gated) | Nightly or every 4 h | **Recommended** |
| 3 `pull_stock_balances_for_wms` | Daily | Optional |
| 4 Per-item refresh | On demand only | UI |

---

## Logging & failure handling (desktop)

1. Log each run: URL, HTTP status, `message.ok` / `ok`, counts (`balances`, `released_cartons`, errors).
2. On **401/403**: fix API key or ERP roles; do not retry blindly.
3. On **timeout**: retry same **`start`** page once; then alert.
4. Keep **`known_names`** queue until Job 1 returns balances for that voucher.
5. After Job 2 release, optionally GET same `name` and assert **`reserved_qty == 0`**.

---

## Quick curl test (replace values)

```bash
curl -sS -X POST \
  "{ERP_BASE}/api/method/printechs_wms.api.stock_balance.pull_stock_transactions_for_wms" \
  -H "Authorization: token {API_KEY}:{API_SECRET}" \
  -H "Content-Type: application/json" \
  -d '{"company":"{COMPANY}","from_date":"2026-10-07","to_date":"2026-10-07","replace":1,"page_size":10,"start":0}'
```

```bash
curl -sS -X POST \
  "{ERP_BASE}/api/method/printechs_wms.api.stock_balance.release_wms_reserved_on_carton_close" \
  -H "Authorization: token {API_KEY}:{API_SECRET}" \
  -H "Content-Type: application/json" \
  -d '{"item_code":"310260","warehouse":"{MAIN_WH}","company":"{COMPANY}","location_id":"L023-OWSHEL-035C","carton_id":"CNWH46559","refresh_item":0}'
```

---

## Related docs

- `doc/STOCK_TRANSACTION_PULL.md` — qty apply rules, API 1 / API 2
- `doc/DESKTOP_STOCK_REFRESH.md` — refresh, reserved PUT, carton close

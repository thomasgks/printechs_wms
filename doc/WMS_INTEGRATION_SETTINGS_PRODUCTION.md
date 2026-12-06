# WMS Integration Settings — production (`printechsdammam`)

Your URL shows **New WMS Integration Settings** because the site still treats this DocType as a **normal list** (`issingle = 0`). There must be **only one** settings record (Single).

## 1. On the production server (SSH)

```bash
cd /path/to/frappe-bench
git pull   # latest printechs_wms with repair patch + after_migrate
bench --site <production-site> migrate
bench --site <production-site> execute printechs_wms.patches.repair_wms_integration_settings_doctype.execute
bench --site <production-site> clear-cache
bench build --app printechs_wms
bench restart
```

Replace `<production-site>` with the site name for `printechsdammam.dyndns.org:88`.

## 2. Open the correct screen

Close any **New WMS Integration Settings** tab.

Open: **`https://printechsdammam.dyndns.org:88/app/wms-integration-settings`**

You should see **one form** (no random name in the URL, no **Name** field).

## 3. Values to enter (fill once)

| Field | Suggested value |
|--------|------------------|
| **WMS Base URL** | URL of your **WMS API** as seen from the WMS server (e.g. `http://127.0.0.1:8080` or `http://localhost:3000`). Not the ERP URL. |
| **WMS API Token** | Only if ERP calls WMS; leave blank if only WMS → ERP push/pull. |
| **WMS Inbound API Key** | Long random secret (same on ERP and WMS scheduler header `X-WMS-Integration-Key`). |
| **Dashboard Stale Warning** | `300` |
| **Default Receiving Warehouse** | `Main Warehouse - MAATC` (or your main WH name) |
| **Default Source Warehouse** | Same main warehouse |
| **Default Target Warehouse** | Main warehouse or primary store warehouse |
| **Auto Create PR / SE (Draft)** | Keep checked if you use legacy integration events |

Save once.

## 4. WMS scheduler (warehouse server)

Use the same **Inbound API Key** when POSTing to:

- `printechs_wms.api.wms_tracking_push.receive_tracking_batch`
- `printechs_wms.api.wms_dashboard.upsert_snapshot` (or `wms_tracking_push.receive_dashboard_snapshot`)

ERP URL base: `https://printechsdammam.dyndns.org:88/api/method/`

Auth: Frappe **API Key/Secret** + header `X-WMS-Integration-Key`.

## 5. If you must save from the “New” screen (temporary)

Only if repair cannot run yet:

1. **Name:** `WMS Integration Settings` (exactly).
2. Fill other fields as above.
3. Save — then run repair on the server so future opens use Single.

Do **not** create multiple named settings documents.

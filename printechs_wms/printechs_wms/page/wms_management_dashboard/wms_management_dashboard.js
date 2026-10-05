frappe.pages["wms-management-dashboard"].on_page_load = function (wrapper) {
	const page = frappe.ui.make_app_page({
		parent: wrapper,
		title: __("WMS Management Dashboard"),
		single_column: true,
	});

	page.wms_dashboard = new WMSManagementDashboard(page);
};

class WMSManagementDashboard {
	constructor(page) {
		this.page = page;
		this.make_controls();
		this.load();
	}

	make_controls() {
		this.page.add_button(__("Refresh"), () => this.load(), { btn_class: "btn-primary" });
		this.page.add_button(__("Carton Activity"), () => {
			frappe.set_route("List", "WMS Carton Activity");
		});
		this.page.add_button(__("Dashboard Snapshot"), () => {
			frappe.set_route("List", "WMS Dashboard Snapshot");
		});

		this.$root = $('<div class="wms-mgmt-dashboard"></div>').appendTo(this.page.main);
	}

	load() {
		this.$root.html(`<p class="text-muted">${__("Loading…")}</p>`);
		frappe.call({
			method: "printechs_wms.api.wms_dashboard.get_management_dashboard",
			callback: (r) => {
				this.render(r.message || {});
			},
		});
	}

	render(data) {
		const meta = data.meta || {};
		const dash = data.dashboard || {};
		const kpis = dash.kpis || {};
		const wh = frappe.utils.escape_html(data.warehouse || "");

		let stale = "";
		if (meta.stale_warning) {
			stale = `<div class="alert alert-warning">${frappe.utils.escape_html(meta.stale_warning)}</div>`;
		} else if (meta.message) {
			stale = `<div class="alert alert-info">${frappe.utils.escape_html(meta.message)}</div>`;
		}

		const lastPush = meta.last_wms_push_at
			? frappe.datetime.str_to_user(meta.last_wms_push_at)
			: __("Never");
		const asOf = meta.as_of_utc ? frappe.datetime.str_to_user(meta.as_of_utc) : "—";

		const kpiCards = Object.keys(kpis).length
			? Object.entries(kpis)
					.map(
						([k, v]) => `
				<div class="col-sm-6 col-md-3" style="margin-bottom:12px;">
					<div class="widget-group-body">
						<div class="number-widget-box" style="padding:12px;border:1px solid var(--border-color);border-radius:8px;">
							<div class="text-muted small">${frappe.utils.escape_html(k.replace(/_/g, " "))}</div>
							<div class="h4">${frappe.utils.escape_html(String(v))}</div>
						</div>
					</div>
				</div>`
					)
					.join("")
			: `<div class="col-xs-12"><p class="text-muted">${__(
					"No KPI data yet. WMS server must POST to receive_dashboard_snapshot (see doc/WMS_ERP_TRACKING_DASHBOARD_INTEGRATION.md)."
			  )}</p></div>`;

		const asnRows = (dash.asn_summary || [])
			.map(
				(r) => `<tr>
				<td>${frappe.utils.escape_html(r.asn_ref || "")}</td>
				<td class="text-right">${r.expected_cartons ?? "—"}</td>
				<td class="text-right">${r.completed_today ?? "—"}</td>
				<td class="text-right">${r.completed_total ?? "—"}</td>
				<td class="text-right">${r.outstanding ?? "—"}</td>
			</tr>`
			)
			.join("");

		const mrRows = (dash.mr_summary || [])
			.map(
				(r) => `<tr>
				<td>${frappe.utils.escape_html(r.material_request || "")}</td>
				<td>${frappe.utils.escape_html(r.store || "")}</td>
				<td class="text-right">${r.requested_qty ?? "—"}</td>
				<td class="text-right">${r.dispatched_qty ?? "—"}</td>
				<td class="text-right">${r.in_process_qty ?? "—"}</td>
				<td class="text-right">${r.remaining_qty ?? "—"}</td>
			</tr>`
			)
			.join("");

		this.$root.html(`
			${stale}
			<p><b>${__("Warehouse")}:</b> ${wh} &nbsp;|&nbsp;
			<b>${__("Snapshot as of")}:</b> ${asOf} &nbsp;|&nbsp;
			<b>${__("Last WMS push")}:</b> ${lastPush} &nbsp;|&nbsp;
			<b>${__("ERP posting pending")}:</b> ${meta.posting_queue_pending ?? 0}</p>
			<h5>${__("KPIs")}</h5>
			<div class="row">${kpiCards}</div>
			<h5 style="margin-top:16px;">${__("ASN summary")}</h5>
			<div class="table-responsive">
				<table class="table table-bordered table-sm">
					<thead><tr><th>ASN</th><th class="text-right">${__("Expected")}</th><th class="text-right">${__(
						"Today"
					)}</th><th class="text-right">${__("Total done")}</th><th class="text-right">${__(
						"Outstanding"
					)}</th></tr></thead>
					<tbody>${asnRows || `<tr><td colspan="5" class="text-muted">${__("No ASN rows in snapshot")}</td></tr>`}</tbody>
				</table>
			</div>
			<h5>${__("MR summary")}</h5>
			<div class="table-responsive">
				<table class="table table-bordered table-sm">
					<thead><tr><th>MR</th><th>${__("Store")}</th><th class="text-right">${__(
						"Requested"
					)}</th><th class="text-right">${__("Dispatched")}</th><th class="text-right">${__(
						"In process"
					)}</th><th class="text-right">${__("Remaining")}</th></tr></thead>
					<tbody>${mrRows || `<tr><td colspan="6" class="text-muted">${__("No MR rows in snapshot")}</td></tr>`}</tbody>
				</table>
			</div>
		`);
	}
}

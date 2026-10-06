frappe.pages["wms-management-dashboard"].on_page_load = function (wrapper) {
	frappe.require("/assets/printechs_wms/css/wms_management_dashboard.css");

	const page = frappe.ui.make_app_page({
		parent: wrapper,
		title: __("WMS Management Dashboard"),
		single_column: true,
	});

	page.wms_dashboard = new WMSManagementDashboard(page);
};

const WMS_SECTIONS = [
	{ id: "inbound", title: __("Inbound"), accent: "var(--wms-inbound)" },
	{ id: "outbound", title: __("Outbound"), accent: "var(--wms-outbound)" },
	{ id: "erp", title: __("ERP posting"), accent: "var(--wms-erp)" },
	{ id: "count", title: __("Cycle count"), accent: "var(--wms-count)" },
];

const WMS_ALERT_KEYS = new Set([
	"pr_failed",
	"se_failed",
	"to_se_failed",
	"wms_stock_move_pending",
	"dispatch_se_pending",
]);

class WMSManagementDashboard {
	constructor(page) {
		this.page = page;
		this.showDetails = false;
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
		this.$root.html(
			`<div class="wms-loading">${__("Loading warehouse snapshot…")}</div>`
		);
		frappe.call({
			method: "printechs_wms.api.wms_dashboard.get_management_dashboard",
			callback: (r) => {
				this.render(r.message || {});
			},
		});
	}

	_formatCount(n) {
		if (n == null || n === "") return "—";
		const num = Number(n);
		if (Number.isNaN(num)) return String(n);
		return num.toLocaleString();
	}

	_renderSummaryStrip(snapshot) {
		const mr = snapshot.material_requests || {};
		const ti = snapshot.transfer_in || {};
		const erp = snapshot.erp || {};
		const pills = [
			{ lbl: __("MR open"), val: mr.pending, accent: "var(--wms-outbound)" },
			{ lbl: __("MR outstanding"), val: mr.outstanding_lines, accent: "var(--wms-outbound)" },
			{ lbl: __("Transfer in"), val: ti.pending, accent: "var(--wms-inbound)" },
			{ lbl: __("SE pending"), val: erp.se_pending, accent: "var(--wms-erp)" },
			{ lbl: __("Online devices"), val: snapshot.online_devices ?? 0, accent: "#64748b" },
		];
		return `<div class="wms-summary-strip">${pills
			.map(
				(p) => `
			<div class="wms-summary-pill">
				<div class="val" style="color:${p.accent}">${this._formatCount(p.val)}</div>
				<div class="lbl">${frappe.utils.escape_html(p.lbl)}</div>
			</div>`
			)
			.join("")}</div>`;
	}

	_renderWmsCards(snapshot) {
		const esc = (v) => frappe.utils.escape_html(String(v ?? ""));
		const cards = snapshot.cards || [];
		if (!cards.length) return "";

		let html = this._renderSummaryStrip(snapshot);

		if (snapshot.attention) {
			html += `
			<div class="wms-attention">
				<span class="wms-attention-icon">⚠</span>
				<div>${esc(snapshot.attention)}</div>
			</div>`;
		}

		for (const sec of WMS_SECTIONS) {
			const group = cards.filter((c) => c.section === sec.id);
			if (!group.length) continue;

			html += `
			<div class="wms-section wms-section--${sec.id}">
				<div class="wms-section-head">
					<span class="wms-section-dot"></span>
					<h5>${sec.title}</h5>
				</div>
				<div class="wms-card-grid">`;

			for (const c of group) {
				const countNum = Number(c.count);
				const isZero = c.count != null && !Number.isNaN(countNum) && countNum === 0;
				const isActive = !isZero && c.count != null && c.count !== "";
				const isAlert = WMS_ALERT_KEYS.has(c.key) && isActive;

				const classes = ["wms-kpi-card"];
				if (isZero) classes.push("is-zero");
				if (isActive) classes.push("is-active");
				if (isAlert) classes.push("is-alert");

				const qty =
					c.qty != null && c.qty !== ""
						? `<div class="wms-kpi-qty">${this._formatCount(c.qty)} ${__("pcs")}</div>`
						: "";

				html += `
				<div class="${classes.join(" ")}" style="--wms-accent:${sec.accent}">
					<div class="wms-kpi-label">${esc(c.label)}</div>
					<div class="wms-kpi-value">${this._formatCount(c.count)}</div>
					${qty}
					<div class="wms-kpi-hint">${esc(c.hint || "")}</div>
				</div>`;
			}
			html += `</div></div>`;
		}
		return html;
	}

	_renderDetailTables(dash) {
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

		if (!asnRows && !mrRows) {
			return `<p class="text-muted small wms-detail-toggle">${__(
				"Per-ASN / per-MR detail rows are not included in this WMS snapshot yet."
			)}</p>`;
		}

		return `
			<h5 class="text-muted" style="margin-top:2rem;font-size:13px;">${__("Detail tables")}</h5>
			<h6>${__("ASN summary")}</h6>
			<div class="table-responsive">
				<table class="table table-bordered table-sm">
					<thead><tr><th>ASN</th><th class="text-right">${__("Expected")}</th><th class="text-right">${__(
						"Today"
					)}</th><th class="text-right">${__("Total done")}</th><th class="text-right">${__(
						"Outstanding"
					)}</th></tr></thead>
					<tbody>${asnRows || `<tr><td colspan="5" class="text-muted">${__("No rows")}</td></tr>`}</tbody>
				</table>
			</div>
			<h6>${__("MR summary")}</h6>
			<div class="table-responsive">
				<table class="table table-bordered table-sm">
					<thead><tr><th>MR</th><th>${__("Store")}</th><th class="text-right">${__(
						"Requested"
					)}</th><th class="text-right">${__("Dispatched")}</th><th class="text-right">${__(
						"In process"
					)}</th><th class="text-right">${__("Remaining")}</th></tr></thead>
					<tbody>${mrRows || `<tr><td colspan="6" class="text-muted">${__("No rows")}</td></tr>`}</tbody>
				</table>
			</div>`;
	}

	render(data) {
		const meta = data.meta || {};
		const dash = data.dashboard || {};
		const wmsSnap = dash.snapshot || dash;
		const kpis = dash.kpis || {};
		const wh = frappe.utils.escape_html(data.warehouse || "");

		let banner = "";
		if (meta.stale_warning) {
			banner = `<div class="alert alert-warning">${frappe.utils.escape_html(
				meta.stale_warning
			)}</div>`;
		} else if (meta.message) {
			banner = `<div class="alert alert-info">${frappe.utils.escape_html(meta.message)}</div>`;
		}

		const lastPush = meta.last_wms_push_at
			? frappe.datetime.str_to_user(meta.last_wms_push_at)
			: __("Never");
		const asOf = meta.as_of_utc ? frappe.datetime.str_to_user(meta.as_of_utc) : "—";

		let body = this._renderWmsCards(wmsSnap);
		if (!body && Object.keys(kpis).length) {
			body = `<div class="wms-card-grid">${Object.entries(kpis)
				.map(
					([k, v]) => `
				<div class="wms-kpi-card is-active">
					<div class="wms-kpi-label">${frappe.utils.escape_html(k.replace(/_/g, " "))}</div>
					<div class="wms-kpi-value">${frappe.utils.escape_html(String(v))}</div>
				</div>`
				)
				.join("")}</div>`;
		}
		if (!body) {
			body = `<p class="text-muted">${__("No dashboard cards in snapshot yet.")}</p>`;
		}

		this.$root.html(`
			${banner}
			<div class="wms-meta-bar">
				<span class="wms-meta-item"><strong>${__("Warehouse")}</strong> ${wh}</span>
				<span class="wms-meta-divider">|</span>
				<span class="wms-meta-item"><strong>${__("Snapshot")}</strong> ${asOf}</span>
				<span class="wms-meta-divider">|</span>
				<span class="wms-meta-item"><strong>${__("Last push")}</strong> ${lastPush}</span>
				<span class="wms-meta-divider">|</span>
				<span class="wms-meta-item"><strong>${__("ERP queue")}</strong> ${meta.posting_queue_pending ?? 0}</span>
			</div>
			${body}
			${this._renderDetailTables(dash)}
		`);
	}
}

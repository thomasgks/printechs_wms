/* WMS Stock Ledger Entry — list view: prefer grid report, richer columns */

frappe.listview_settings["WMS Stock Ledger Entry"] = {
	hide_name_column: true,

	get_indicator(doc) {
		const evt = doc.event_type || "";
		const colors = {
			Receive: "green",
			Putaway: "blue",
			Transfer: "orange",
			Pick: "purple",
			CycleCount: "yellow",
			Adjust: "red",
		};
		return [__(evt || "Movement"), colors[evt] || "grey", `event_type,=,${evt}`];
	},

	onload(listview) {
		frappe.require("/assets/printechs_wms/css/wms_stock_ledger_entry.css");

		listview.page.set_title_sub(
			__("Use Ledger Grid for filters and full columns. Entries are created by WMS movements.")
		);

		listview.page.clear_primary_action();
		listview.page.set_primary_action(__("Ledger Grid"), () => {
			frappe.set_route("query-report", "WMS Stock Ledger Entry");
		});

		listview.page.add_inner_button(__("Refresh list"), () => listview.refresh());

		if (!listview.wms_sle_banner_added) {
			listview.wms_sle_banner_added = true;
			const $banner = $(`
				<div class="wms-sle-list-banner">
					<span>${__(
						"Tip: Open <b>Ledger Grid</b> for the full spreadsheet view (qty +/-, carton, filters)."
					)}</span>
					<button type="button" class="btn btn-xs btn-primary wms-sle-open-grid">${__(
						"Open Ledger Grid"
					)}</button>
				</div>
			`);
			$banner.find(".wms-sle-open-grid").on("click", () => {
				frappe.set_route("query-report", "WMS Stock Ledger Entry");
			});
			listview.$page.find(".layout-main-section-wrapper").prepend($banner);
		}
	},

	formatters: {
		qty_change(value) {
			const n = parseFloat(value) || 0;
			if (n > 0) {
				return `<span class="wms-sle-qty-plus">+${frappe.format(n, { fieldtype: "Float", precision: 0 })}</span>`;
			}
			if (n < 0) {
				return `<span class="wms-sle-qty-minus">${frappe.format(n, { fieldtype: "Float", precision: 0 })}</span>`;
			}
			return frappe.format(0, { fieldtype: "Float", precision: 0 });
		},
		qty_after(value) {
			return `<span class="wms-sle-qty-after">${frappe.format(value || 0, {
				fieldtype: "Float",
				precision: 0,
			})}</span>`;
		},
	},
};

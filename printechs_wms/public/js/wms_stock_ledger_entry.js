/* WMS Stock Ledger Entry — read-only detail form with summary header */

const WMS_SLE_EVENT_COLORS = {
	Receive: "green",
	Putaway: "blue",
	Transfer: "orange",
	Pick: "purple",
	CycleCount: "yellow",
	Adjust: "red",
};

frappe.ui.form.on("WMS Stock Ledger Entry", {
	refresh(frm) {
		frappe.require("/assets/printechs_wms/css/wms_stock_ledger_entry.css");

		if (!frm.is_new()) {
			frm.set_read_only();
		}

		frm.add_custom_button(__("Ledger Grid"), () => {
			frappe.set_route("query-report", "WMS Stock Ledger Entry");
		}, __("View"));

		if (frm.doc.item_code) {
			frm.add_custom_button(__("Item history"), () => {
				frappe.set_route("query-report", "WMS Stock Ledger Entry", {
					item_code: frm.doc.item_code,
				});
			}, __("View"));
		}

		wms_sle_render_summary(frm);

		if (frm.doc.voucher_doctype && frm.doc.voucher_name && frappe.model.can_read(frm.doc.voucher_doctype)) {
			frm.add_custom_button(__(frm.doc.voucher_name), () => {
				frappe.set_route("Form", frm.doc.voucher_doctype, frm.doc.voucher_name);
			}, __("Open"));
		}
	},
});

function wms_sle_render_summary(frm) {
	if (frm.is_new()) return;

	const qty = parseFloat(frm.doc.qty_change) || 0;
	const qty_class = qty > 0 ? "wms-sle-qty-plus" : qty < 0 ? "wms-sle-qty-minus" : "";
	const evt = frm.doc.event_type || "";
	const pill = WMS_SLE_EVENT_COLORS[evt] || "grey";

	const html = `
		<div class="wms-sle-form-summary">
			<div class="wms-sle-form-summary-left">
				<span class="indicator-pill ${pill}">${frappe.utils.escape_html(evt || __("Movement"))}</span>
				<span class="text-muted">${frappe.datetime.str_to_user(frm.doc.posting_datetime) || ""}</span>
			</div>
			<div class="wms-sle-form-summary-qty">
				<div class="wms-sle-form-qty-block">
					<div class="text-muted small">${__("Qty change")}</div>
					<div class="${qty_class} wms-sle-form-qty-val">${frappe.format(qty, { fieldtype: "Float", precision: 0 })}</div>
				</div>
				<div class="wms-sle-form-qty-block">
					<div class="text-muted small">${__("Qty after")}</div>
					<div class="wms-sle-qty-after wms-sle-form-qty-val">${frappe.format(frm.doc.qty_after || 0, {
						fieldtype: "Float",
						precision: 0,
					})}</div>
				</div>
			</div>
		</div>
	`;

	let $host = frm.fields_dict.section_main && frm.fields_dict.section_main.$wrapper;
	if ($host && $host.length) {
		$host.find(".wms-sle-form-summary").remove();
		$host.prepend(html);
	}
}

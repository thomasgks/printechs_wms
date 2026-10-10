/* Hide Cancel / Amend on ERP form for WMS-managed Stock Entries. */
frappe.ui.form.on("Stock Entry", {
	refresh(frm) {
		if (frm.is_new() || !frm.doc.name) {
			return;
		}
		frappe.call({
			method: "printechs_wms.api.stock_entry_wms_hooks.check_wms_managed_stock_entry",
			args: { name: frm.doc.name },
			callback(r) {
				if (!r.message) {
					return;
				}
				frm.dashboard.add_indicator(__("WMS managed — cancel/amend from desktop"), "orange");

				if (frm.doc.docstatus === 1) {
					frm.page.btn_secondary.find(".btn-danger").hide();
					frm.remove_custom_button(__("Cancel"), __("Actions"));
				}
				if (frm.doc.docstatus === 1 && typeof frm.disable_amend === "function") {
					frm.disable_amend();
				}
				// ERPNext Amend menu entry
				const amend_label = __("Amend");
				frm.page.menu.find("li").each(function () {
					const $a = $(this).find("a");
					if (($a.text() || "").trim() === amend_label) {
						$(this).hide();
					}
				});
			},
		});
	},
});

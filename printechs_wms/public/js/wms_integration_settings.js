/* WMS Integration Settings must be a Single — avoid stray "New" routes. */

frappe.ui.form.on("WMS Integration Settings", {
	onload(frm) {
		if (frm.is_new()) {
			frappe.set_route("Form", "WMS Integration Settings");
		}
	},
});

frappe.listview_settings["WMS Integration Settings"] = {
	onload(listview) {
		listview.page.btn_primary.hide();
		frappe.set_route("Form", "WMS Integration Settings");
	},
};

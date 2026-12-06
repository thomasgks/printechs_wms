frappe.query_reports["WMS vs ERP Stock Variance"] = {
	filters: [
		{
			fieldname: "company",
			label: __("Company"),
			fieldtype: "Link",
			options: "Company",
			reqd: 1,
			default: frappe.defaults.get_user_default("Company"),
		},
		{
			fieldname: "warehouse",
			label: __("Warehouse"),
			fieldtype: "Link",
			options: "Warehouse",
			reqd: 1,
		},
		{
			fieldname: "item_code",
			label: __("Item"),
			fieldtype: "Link",
			options: "Item",
		},
		{
			fieldname: "only_mismatch",
			label: __("Only Mismatch"),
			fieldtype: "Check",
			default: 1,
		},
		{
			fieldname: "min_variance",
			label: __("Min |Variance|"),
			fieldtype: "Float",
			default: 0.0001,
		},
		{
			fieldname: "limit",
			label: __("Limit"),
			fieldtype: "Int",
			default: 500,
		},
	],

	onload(report) {
		if (frappe.get_route().includes("prepared-report")) {
			frappe.set_route("query-report", "WMS vs ERP Stock Variance");
			return;
		}

		const try_refresh = () => {
			const company = report.get_filter_value("company");
			const warehouse = report.get_filter_value("warehouse");
			if (company && warehouse) {
				report.refresh();
			}
		};

		const ensure_warehouse_then_run = async () => {
			const company = report.get_filter_value("company");
			if (!company) {
				return;
			}
			if (!report.get_filter_value("warehouse")) {
				const rows = await frappe.db.get_list("Warehouse", {
					filters: {
						company,
						is_group: 0,
						name: ["like", "Main Warehouse%"],
					},
					fields: ["name"],
					limit: 1,
					order_by: "name asc",
				});
				if (rows && rows.length) {
					report.set_filter_value("warehouse", rows[0].name);
				}
			}
			try_refresh();
		};

		setTimeout(() => ensure_warehouse_then_run(), 300);
	},
};

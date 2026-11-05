/* WMS ASN Excel import — ships with bench build (replaces Client Script fixture). */

function wms_asn_import_format_created(res) {
	const names = (res.created || [])
		.map((c) => (typeof c === "object" ? c.docname : c))
		.filter(Boolean);
	if (!names.length) {
		return __("No ASN was created.");
	}
	return __("Created: {0}", [names.join(", ")]);
}

function wms_asn_import_format_errors(res) {
	const lines = [];
	(res.errors || []).forEach((e) => {
		if (typeof e === "object") {
			lines.push(`${e.name || "?"}: ${e.error || JSON.stringify(e)}`);
		} else {
			lines.push(String(e));
		}
	});
	return lines.join("\n");
}

function wms_asn_import_show_result(res) {
	res = res || {};
	const hasErrors = (res.errors || []).length > 0;
	const createdText = wms_asn_import_format_created(res);
	const errorsText = wms_asn_import_format_errors(res);
	const notesText = res.note ? String(res.note) : "";

	if (hasErrors) {
		const fields = [
			{
				fieldtype: "Small Text",
				fieldname: "created_summary",
				label: __("Created"),
				read_only: 1,
				default: createdText,
			},
			{
				fieldtype: "Code",
				fieldname: "errors",
				label: __("Errors"),
				read_only: 1,
				options: "JSON",
				default: errorsText || __("None"),
			},
		];
		if (notesText) {
			fields.push({
				fieldtype: "Small Text",
				fieldname: "import_notes",
				label: __("Import notes (help)"),
				read_only: 1,
				default: notesText,
			});
		}

		const d = new frappe.ui.Dialog({
			title: __("Import Completed with Errors"),
			fields,
			size: "large",
			primary_action_label: __("Back to ASN list"),
			primary_action() {
				d.hide();
				frappe.set_route("List", "WMS ASN");
			},
		});
		d.show();
		["errors"].forEach((fn) => {
			const $input = d.fields_dict[fn]?.$wrapper?.find("textarea");
			if ($input?.length) {
				$input.css({ height: "160px", "font-family": "monospace", "font-size": "12px" });
			}
		});
		return;
	}

	const names = (res.created || [])
		.map((c) => (typeof c === "object" ? c.docname : c))
		.filter(Boolean);
	frappe.show_alert({
		message: __("Created {0} ASN(s): {1}", [
			res.count || names.length,
			names.join(", ") || "—",
		]),
		indicator: "green",
	});
	frappe.set_route("List", "WMS ASN");
}

frappe.ui.form.on("WMS ASN", {
	refresh(frm) {
		frm.add_custom_button(__("Import from Excel"), () => {
			new frappe.ui.FileUploader({
				doctype: frm.doctype,
				docname: frm.docname,
				folder: "Home",
				restrictions: { allowed_file_types: [".xlsx"] },
				on_success(file) {
					frappe.call({
						method: "printechs_wms.api.asn_import_ui.import_wms_asn_excel",
						args: { file_url: file.file_url, submit: 0 },
						freeze: true,
						freeze_message: __("Importing ASN from Excel..."),
						callback(r) {
							wms_asn_import_show_result(r.message || {});
						},
					});
				},
			});
		});
	},
});

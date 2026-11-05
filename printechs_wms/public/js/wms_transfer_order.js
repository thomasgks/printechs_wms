/* ERPNext-only: horizontal showroom matrix in dialog (wms_sync APIs unchanged). */

function wms_to_ensure_css() {
	if (window.__wms_to_matrix_css) return;
	window.__wms_to_matrix_css = true;
	frappe.require("/assets/printechs_wms/css/wms_transfer_order.css");
}

function wms_to_hide_inline_matrix(frm) {
	const hide = (fieldname) => {
		const fd = frm.fields_dict[fieldname];
		if (!fd || !fd.$wrapper) return;
		const $section = fd.$wrapper.closest(".form-section");
		if ($section.length) {
			$section.hide();
		} else {
			fd.$wrapper.hide();
		}
	};
	hide("section_showroom_matrix");
	hide("showroom_matrix_html");
}

function wms_to_short_store_label(store) {
	const s = (store || "").trim();
	if (!s) return "";
	const m = s.match(/^(\d{2,4})\s*-/);
	if (m) return m[1];
	if (s.length > 12) return s.slice(0, 10) + "…";
	return s;
}

function wms_to_render_matrix(frm, data, $container) {
	wms_to_ensure_css();
	if (!$container || !$container.length) return;

	frm.wms_matrix_data = data;

	if (!data || !data.ok) {
		$container.html(
			`<div class="wms-to-matrix-empty text-muted">${frappe.utils.escape_html(
				(data && data.message) ||
					__("Link a Shipment and save, then open this view again.")
			)}</div>`
		);
		return;
	}

	const stores = data.stores || [];
	const rows = data.rows || [];
	const can_edit = frm.doc.docstatus === 0 && !frm.is_new();

	const status_pill = data.can_submit
		? `<span class="indicator-pill green">${__("Ready to submit")}</span>`
		: `<span class="indicator-pill red">${__("Over-allocated — reduce showroom qty")}</span>`;

	let summary = `<div class="wms-to-matrix-summary">`;
	summary += `<div class="wms-to-matrix-summary-row">`;
	summary += `<span><strong>${__("Shipment")}:</strong> ${frappe.utils.escape_html(data.asn || "—")}</span>`;
	summary += status_pill;
	summary += `</div>`;
	summary += `<div class="text-muted small">${__(
		"Putaway"
	)} = ${__("Ship qty")} − ${__("Showroom total")} (${__("warehouse remainder, display only")})</div>`;
	if (can_edit) {
		summary += `<div class="wms-to-matrix-edit-hint small">${__(
			"Click a yellow showroom cell, type qty, then Tab or click outside — saves automatically. Putaway and Ship are read-only."
		)}</div>`;
	} else {
		summary += `<div class="text-muted small">${__(
			"Submitted or read-only — showroom qty cannot be changed here."
		)}</div>`;
	}
	summary += `</div>`;

	let thead = `<tr><th class="wms-sticky-col">${__("Item")}</th><th class="wms-col-ship">${__("Ship")}</th>`;
	for (const s of stores) {
		const short = wms_to_short_store_label(s);
		thead += `<th class="wms-col-store" title="${frappe.utils.escape_html(s)}">${frappe.utils.escape_html(
			short
		)}</th>`;
	}
	thead += `<th class="wms-col-putaway">${__("Putaway")}</th></tr>`;

	let tbody = "";
	for (const row of rows) {
		const item_code = row.item_code == null ? "" : String(row.item_code);
		const putaway_class = row.putaway < -0.0001 ? "wms-putaway-over" : "wms-putaway-ok";
		tbody += `<tr data-item="${frappe.utils.escape_html(item_code)}">`;
		tbody += `<td class="wms-sticky-col">${frappe.utils.escape_html(item_code)}</td>`;
		tbody += `<td class="text-right wms-col-ship"><b>${frappe.format(row.shipment_qty, {
			fieldtype: "Float",
			precision: 0,
		})}</b></td>`;
		for (const s of stores) {
			const q = (row.store_qtys && row.store_qtys[s]) || 0;
			if (can_edit) {
				const store_esc = frappe.utils.escape_html(s);
				tbody += `<td class="text-right wms-col-editable"><input type="number" min="0" step="1" inputmode="numeric" class="wms-matrix-qty" data-store="${store_esc}" value="${
					q ? q : ""
				}" placeholder="0" title="${__("Edit qty for store"				)} ${store_esc}" aria-label="${frappe.utils.escape_html(
					item_code
				)} ${store_esc}" /></td>`;
			} else {
				tbody += `<td class="text-right">${q ? frappe.format(q, { fieldtype: "Float", precision: 0 }) : ""}</td>`;
			}
		}
		tbody += `<td class="text-right ${putaway_class}">${frappe.format(row.putaway, {
			fieldtype: "Float",
			precision: 0,
		})}</td>`;
		tbody += `</tr>`;
	}

	$container.html(`
		<div class="wms-to-matrix-root">
			${summary}
			<div class="wms-to-matrix-wrap">
				<table class="table table-bordered table-sm wms-to-matrix-table">
					<thead>${thead}</thead>
					<tbody>${tbody || `<tr><td colspan="${stores.length + 3}" class="text-muted">${__(
						"No rows — close and use Load from Shipment on the Transfer Order."
					)}</td></tr>`}</tbody>
				</table>
			</div>
		</div>
	`);

	if (can_edit) {
		const save_cell = ($input) => {
			const prev = $input.data("wms-prev-qty");
			const qty = $input.val();
			const normalized = qty === "" ? "0" : String(qty);
			if (prev !== undefined && String(prev) === normalized) {
				return;
			}
			const $tr = $input.closest("tr");
			const item_code = $tr.attr("data-item");
			const store = $input.attr("data-store");
			frappe.call({
				method: "printechs_wms.api.transfer_order_erp_ui.update_matrix_cell",
				args: {
					transfer_order: frm.doc.name,
					item_code,
					store,
					qty: qty === "" ? 0 : qty,
				},
				freeze: true,
				callback(r) {
					wms_to_render_matrix(frm, r.message, $container);
					frm.refresh_field("items");
					wms_to_update_matrix_button_indicator(frm, r.message);
				},
			});
		};

		$container.find(".wms-matrix-qty").each(function () {
			const $input = $(this);
			$input.data("wms-prev-qty", $input.val() === "" ? "0" : String($input.val()));
		});

		$container
			.find(".wms-matrix-qty")
			.on("focus", function () {
				$(this).select();
			})
			.on("change", function () {
				save_cell($(this));
			})
			.on("keydown", function (e) {
				if (e.key === "Enter") {
					e.preventDefault();
					$(this).trigger("change");
					const $inputs = $container.find(".wms-matrix-qty");
					const idx = $inputs.index(this);
					if (idx >= 0 && idx < $inputs.length - 1) {
						$inputs.eq(idx + 1).focus();
					}
				}
			});
	}
}

function wms_to_update_matrix_button_indicator(frm, data) {
	const $btn = frm.wms_matrix_toggle_btn;
	if (!$btn || !$btn.length) return;
	const ok = data && data.ok && data.can_submit;
	$btn.removeClass("btn-default btn-primary btn-danger");
	if (!data || !data.ok) {
		$btn.addClass("btn-default");
		return;
	}
	$btn.addClass(ok ? "btn-primary" : "btn-danger");
}

function wms_to_fetch_matrix(frm, callback) {
	if (frm.is_new()) {
		callback({ ok: false, message: __("Save the Transfer Order first.") });
		return;
	}
	frappe.call({
		method: "printechs_wms.api.transfer_order_erp_ui.get_transfer_order_matrix",
		args: { transfer_order: frm.doc.name },
		callback(r) {
			if (r.exc) {
				callback({
					ok: false,
					message: __("Could not load showroom matrix. Check Error Log or try again."),
				});
				return;
			}
			callback(r.message || { ok: false, message: __("Empty response from server.") });
		},
		error(r) {
			callback({
				ok: false,
				message:
					(r && r.message) ||
					__("Network or server error while loading the matrix."),
			});
		},
	});
}

function wms_to_open_matrix_dialog(frm) {
	wms_to_ensure_css();

	if (frm.wms_matrix_dialog && frm.wms_matrix_dialog.$wrapper.is(":visible")) {
		return;
	}

	const $body = $('<div class="wms-to-matrix-dialog-body"></div>');
	const dialog_opts = {
		title: __("Showroom allocation"),
		size: "extra-large",
		static: true,
		primary_action_label: __("Done"),
		primary_action() {
			d.hide();
		},
	};
	if (frm.doc.docstatus === 0 && frm.doc.asn) {
		dialog_opts.secondary_action_label = __("Distribute evenly");
		dialog_opts.secondary_action = () => {
			frappe.call({
				method: "printechs_wms.api.transfer_order_erp_ui.distribute_showrooms_evenly",
				args: { transfer_order: frm.doc.name },
				freeze: true,
				callback(r) {
					wms_to_render_matrix(frm, r.message, $body);
					wms_to_update_matrix_button_indicator(frm, r.message);
					frm.reload_doc();
				},
			});
		};
	}
	const d = new frappe.ui.Dialog(dialog_opts);
	d.$wrapper.addClass("wms-to-matrix-dialog");
	d.show();
	d.$wrapper.find(".modal-dialog").css("max-width", "96vw");
	const $modalBody = d.$wrapper.find(".modal-body");
	$modalBody.empty().append($body);

	frm.wms_matrix_dialog = d;
	frm.wms_matrix_dialog_body = $body;
	$body.html(`<div class="text-muted wms-to-matrix-loading">${__("Loading…")}</div>`);

	const paint_matrix = (data) => {
		const $target = frm.wms_matrix_dialog_body;
		if (!$target || !$target.length) return;
		try {
			wms_to_render_matrix(frm, data, $target);
			wms_to_update_matrix_button_indicator(frm, data);
		} catch (e) {
			console.error("WMS TO matrix render failed", e);
			$target.html(
				`<div class="wms-to-matrix-empty text-danger">${frappe.utils.escape_html(
					__("Could not display matrix. Hard-refresh the browser (Ctrl+F5) and try again.")
				)}</div>`
			);
		}
	};

	frappe.require("/assets/printechs_wms/css/wms_transfer_order.css", () => {
		wms_to_fetch_matrix(frm, paint_matrix);
	});

	d.$wrapper.on("hidden.bs.modal", () => {
		frm.wms_matrix_dialog = null;
	});
}

function wms_to_add_matrix_toggle(frm) {
	if (frm.is_new()) return;

	frm.wms_matrix_toggle_btn = frm
		.add_custom_button(__("Showroom matrix"), () => wms_to_open_matrix_dialog(frm), __("View"))
		.addClass("wms-to-matrix-toggle-btn");

	wms_to_fetch_matrix(frm, (data) => {
		wms_to_update_matrix_button_indicator(frm, data);
	});
}

frappe.ui.form.on("WMS Transfer Order", {
	refresh(frm) {
		wms_to_hide_inline_matrix(frm);
		wms_to_add_matrix_toggle(frm);

		if (frm.is_new()) return;

		if (frm.doc.docstatus === 0 && frm.doc.asn) {
			frm.add_custom_button(__("Load from Shipment"), () => {
				frappe.confirm(
					__(
						"Replace item lines with all Shipment items? Showroom qty will start at 0 (Putaway = full qty until you allocate)."
					),
					() => {
						frappe.call({
							method: "printechs_wms.api.transfer_order_erp_ui.load_transfer_order_from_shipment",
							args: { transfer_order: frm.doc.name },
							freeze: true,
							callback(r) {
								wms_to_update_matrix_button_indicator(frm, r.message);
								if (frm.wms_matrix_dialog && frm.wms_matrix_dialog.$wrapper.is(":visible")) {
									const $body = frm.wms_matrix_dialog.$wrapper.find(".wms-to-matrix-dialog-body");
									wms_to_render_matrix(frm, r.message, $body);
								}
								frm.reload_doc();
							},
						});
					}
				);
			});
		}
	},

	asn() {
		/* matrix loads when dialog opens */
	},
});

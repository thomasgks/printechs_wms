/* WMS bin/carton drilldown — ERPNext Item stock widget (Dashboard tab legacy + Inventory tab). */
const WMS_DRILLDOWN_PANEL_SEL = "#wms_drilldown_panel, .wms-drilldown-panel";

let wms_drilldown_css_loaded = false;

function wms_ensure_drilldown_styles() {
	if (wms_drilldown_css_loaded) {
		return;
	}
	wms_drilldown_css_loaded = true;
	frappe.require("/assets/printechs_wms/css/item_wms_stock_drilldown.css");
}

function wms_drill_icon_html() {
	try {
		if (frappe.utils && typeof frappe.utils.icon === "function") {
			return frappe.utils.icon("map", "md");
		}
	} catch (e) {
		/* ignore */
	}
	return '<span aria-hidden="true">📍</span>';
}

function wms_num(v) {
	const n = Number(v) || 0;
	if (frappe.format) {
		return frappe.format(n, { fieldtype: "Float", precision: 0 });
	}
	return String(n);
}

function wms_format_dt(val) {
	if (!val) {
		return "—";
	}
	if (frappe.datetime && frappe.datetime.str_to_user) {
		return frappe.datetime.str_to_user(val);
	}
	return String(val).slice(0, 16);
}

function wms_esc(v) {
	return frappe.utils.escape_html(String(v ?? ""));
}

function wms_message_html(icon, title, body) {
	return `
    <div class="wms-item-drilldown__hint">
      <span class="wms-item-drilldown__empty-icon" aria-hidden="true">${icon}</span>
      <div>
        <div><strong>${title}</strong></div>
        ${body ? `<div style="margin-top:4px;">${body}</div>` : ""}
      </div>
    </div>
  `;
}

function wms_loading_html(label) {
	return `
    <div class="wms-item-drilldown__loading">
      <div class="spinner spinner-sm"></div>
      <span>${wms_esc(label || __("Loading WMS stock…"))}</span>
    </div>
  `;
}

function wms_is_main_warehouse(warehouse_name) {
	const s = (warehouse_name || "").trim().toLowerCase();
	return s.startsWith("main warehouse");
}

/** Keep Main Warehouse last in ERPNext Stock Levels list (stable WMS drilldown click target). */
function wms_warehouse_label_from_list_row($row) {
	const $wh = $row.find('a[data-type="warehouse"]').first();
	if ($wh.length) {
		return ($wh.attr("data-name") || $wh.text() || "").trim();
	}
	const $link = $row.find("a").first();
	return ($link.text() || "").trim();
}

function wms_sort_main_warehouse_last($host) {
	if (!$host || !$host.length) {
		return;
	}
	const $result = $host.find(".result").first();
	if (!$result.length) {
		return;
	}
	const $items = $result.children(".dashboard-list-item");
	if ($items.length < 2) {
		return;
	}
	const rest = [];
	const main = [];
	$items.each(function () {
		const $row = $(this);
		const label = wms_warehouse_label_from_list_row($row);
		if (wms_is_main_warehouse(label)) {
			main.push(this);
		} else {
			rest.push(this);
		}
	});
	if (!main.length) {
		return;
	}
	rest.forEach((el) => $result.append(el));
	main.forEach((el) => $result.append(el));
}

function wms_install_main_warehouse_sort_hook(frm) {
	if (frm.wms_main_wh_sort_hook_installed) {
		wms_sort_main_warehouse_last(wms_stock_levels_host(frm));
		return;
	}

	const attach = () => {
		const dash = erpnext.item && erpnext.item.item_dashboard;
		if (!dash || dash.__wms_main_wh_sort_hooked) {
			return !!dash;
		}
		const previous = dash.after_refresh;
		dash.after_refresh = function () {
			if (typeof previous === "function") {
				previous.apply(this, arguments);
			}
			wms_sort_main_warehouse_last($(this.parent));
		};
		dash.__wms_main_wh_sort_hooked = true;
		frm.wms_main_wh_sort_hook_installed = true;
		wms_sort_main_warehouse_last($(dash.parent));
		return true;
	};

	if (typeof erpnext !== "undefined" && erpnext.item && erpnext.item.item_dashboard) {
		attach();
		return;
	}
	frappe.require("item-dashboard.bundle.js", () => {
		attach();
	});
}

function wms_render_stats($panel, rows, meta) {
	const n = (v) => Number(v) || 0;
	let totalBalance = n(meta && meta.wms_totals && meta.wms_totals.balance);
	let totalAvailable = n(meta && meta.wms_totals && meta.wms_totals.available);
	let totalReserved = n(meta && meta.wms_totals && meta.wms_totals.reserved);
	if (!meta || !meta.wms_totals) {
		(rows || []).forEach((r) => {
			totalBalance += n(r.balance);
			totalAvailable += n(r.available);
			totalReserved += n(r.reserved);
		});
	}
	const lineCount = (rows || []).length;
	const erp = meta && meta.erp_bin;

	const $totals = $panel.find("#wms_drilldown_totals");
	$totals
		.addClass("is-visible")
		.html(`
      <div class="wms-item-drilldown__stat">
        <div class="wms-item-drilldown__stat-label">${__("WMS floor total")}</div>
        <div class="wms-item-drilldown__stat-value wms-item-drilldown__stat-value--accent">${wms_num(totalBalance)}</div>
      </div>
      <div class="wms-item-drilldown__stat">
        <div class="wms-item-drilldown__stat-label">${__("WMS available")}</div>
        <div class="wms-item-drilldown__stat-value wms-item-drilldown__stat-value--success">${wms_num(totalAvailable)}</div>
      </div>
      <div class="wms-item-drilldown__stat">
        <div class="wms-item-drilldown__stat-label">${__("WMS reserved")}</div>
        <div class="wms-item-drilldown__stat-value" title="${wms_esc(__("Pick/wave holds in WMS — not ERP Bin reserved unless synced"))}">${wms_num(totalReserved)}</div>
      </div>
      <div class="wms-item-drilldown__stat">
        <div class="wms-item-drilldown__stat-label">${__("Bin / carton lines")}</div>
        <div class="wms-item-drilldown__stat-value">${wms_num(lineCount)}</div>
      </div>
      ${
				erp
					? `
      <div class="wms-item-drilldown__stat wms-item-drilldown__stat--erp">
        <div class="wms-item-drilldown__stat-label">${__("ERP Bin (ledger)")}</div>
        <div class="wms-item-drilldown__stat-value">${wms_num(erp.actual_qty)} · ${__("reserved")} ${wms_num(erp.reserved_qty)}</div>
      </div>`
					: ""
			}
    `);

	const note = meta && meta.source_note;
	const $note = $panel.find("#wms_drilldown_note");
	if (note && $note.length) {
		$note.html(wms_esc(note));
	}
}

function wms_hide_stats($panel) {
	$panel.find("#wms_drilldown_totals").removeClass("is-visible").empty();
	$panel.find("#wms_drilldown_note").empty();
}

function wms_render_drilldown_table(rows) {
	const n = (v) => Number(v) || 0;
	let html = `
    <div class="wms-item-drilldown__table-wrap">
      <table class="wms-item-drilldown__table">
        <thead>
          <tr>
            <th>${__("Location")}</th>
            <th>${__("Carton")}</th>
            <th class="wms-item-drilldown__num">${__("Balance")}</th>
            <th class="wms-item-drilldown__num">${__("WMS reserved")}</th>
            <th class="wms-item-drilldown__num">${__("WMS available")}</th>
            <th>${__("Last txn")}</th>
          </tr>
        </thead>
        <tbody>
  `;

	rows.forEach((r) => {
		const reserved = n(r.reserved);
		const reservedCell =
			reserved > 0
				? `<span class="wms-item-drilldown__badge">${wms_num(reserved)}</span>`
				: `<span class="wms-item-drilldown__badge is-zero">${wms_num(0)}</span>`;
		html += `
      <tr>
        <td class="wms-item-drilldown__mono">${wms_esc(r.location || "—")}</td>
        <td class="wms-item-drilldown__mono">${wms_esc(r.carton || "—")}</td>
        <td class="wms-item-drilldown__num wms-item-drilldown__num--balance"><strong>${wms_num(r.balance)}</strong></td>
        <td class="wms-item-drilldown__num">${reservedCell}</td>
        <td class="wms-item-drilldown__num wms-item-drilldown__num--available"><strong>${wms_num(r.available)}</strong></td>
        <td>${wms_esc(wms_format_dt(r.last_txn_datetime))}</td>
      </tr>
    `;
	});

	html += "</tbody></table></div>";
	return html;
}

function wms_panel_shell_html(item_code) {
	const code = wms_esc(item_code);
	return `
    <div id="wms_drilldown_panel" class="wms-item-drilldown wms-drilldown-panel" data-item-code="${code}">
      <div class="wms-item-drilldown__header">
        <div class="wms-item-drilldown__title-row">
          <div class="wms-item-drilldown__icon">${wms_drill_icon_html()}</div>
          <div>
            <div class="wms-item-drilldown__title">${__("WMS stock by location & carton")}</div>
            <div class="wms-item-drilldown__subtitle" id="wms_drilldown_title"></div>
          </div>
        </div>
      </div>
      <div id="wms_drilldown_totals" class="wms-item-drilldown__stats"></div>
      <div id="wms_drilldown_note" class="wms-item-drilldown__note text-muted small"></div>
      <div id="wms_drilldown_body" class="wms-item-drilldown__body"></div>
    </div>
  `;
}

function wms_dashboard_scope(frm) {
	const $dash = frm.dashboard && frm.dashboard.parent;
	return $dash && $dash.length ? $dash : frm.$wrapper;
}

function wms_active_tab_fieldname(frm) {
	const tab = frm.get_active_tab && frm.get_active_tab();
	return tab && tab.df ? tab.df.fieldname : null;
}

function wms_has_stock_levels_html_field(frm) {
	return !!(frm.fields_dict && frm.fields_dict.stock_levels_html);
}

/** Where ERPNext rendered the ItemDashboard for the current form layout. */
function wms_stock_layout_mode(frm) {
	const tab_fn = wms_active_tab_fieldname(frm);

	if (tab_fn === "inventory_section" && wms_has_stock_levels_html_field(frm)) {
		return "inventory";
	}
	if (tab_fn === "dashboard_tab") {
		return "dashboard";
	}

	// Tab not resolved yet: detect where the warehouse list actually is.
	const $inv =
		wms_has_stock_levels_html_field(frm) && frm.fields_dict.stock_levels_html.$wrapper;
	if ($inv && $inv.length && $inv.find("a[data-type='warehouse'], .dashboard-list-item").length) {
		return "inventory";
	}
	const $dash = wms_dashboard_scope(frm);
	if ($dash.find("a[data-type='warehouse'], .dashboard-list-item").length) {
		return "dashboard";
	}
	if ($inv && $inv.length) {
		return "inventory";
	}
	return "dashboard";
}

function wms_stock_levels_host(frm) {
	const mode = wms_stock_layout_mode(frm);
	if (mode === "inventory") {
		const fd = frm.fields_dict.stock_levels_html;
		if (fd && fd.$wrapper && fd.$wrapper.length) {
			return fd.$wrapper;
		}
	}
	return wms_dashboard_scope(frm);
}

function wms_is_stock_tab_active(frm) {
	const tab_fn = wms_active_tab_fieldname(frm);
	if (tab_fn === "inventory_section" || tab_fn === "dashboard_tab") {
		return true;
	}
	// Some builds open Item directly on a section hash without a tab object yet.
	if (!tab_fn && !frm.is_new()) {
		return wms_has_stock_levels_html_field(frm) || !!(frm.dashboard && frm.dashboard.parent);
	}
	return false;
}

function wms_bump_drilldown_generation(frm) {
	frm.wms_drilldown_generation = (frm.wms_drilldown_generation || 0) + 1;
	return frm.wms_drilldown_generation;
}

function wms_teardown_drilldown_panel(frm) {
	if (frm && frm.wms_drilldown_timer) {
		clearInterval(frm.wms_drilldown_timer);
		frm.wms_drilldown_timer = null;
	}
	if (frm) {
		frm.wms_drilldown_warehouse = null;
	}
	wms_dashboard_scope(frm).find(WMS_DRILLDOWN_PANEL_SEL).remove();
	if (wms_has_stock_levels_html_field(frm)) {
		frm.fields_dict.stock_levels_html.$wrapper.find(WMS_DRILLDOWN_PANEL_SEL).remove();
	}
	$(WMS_DRILLDOWN_PANEL_SEL).remove();
}

function wms_find_panel(frm) {
	let $panel = wms_stock_levels_host(frm).find("#wms_drilldown_panel").first();
	if (!$panel.length) {
		$panel = wms_dashboard_scope(frm).find("#wms_drilldown_panel").first();
	}
	return $panel;
}

function wms_panel_item_code(frm) {
	return (wms_find_panel(frm).attr("data-item-code") || "").trim();
}

function wms_reset_drilldown_panel(frm) {
	const item = frm.doc.item_code || "";
	const $panel = wms_find_panel(frm);
	if (!$panel.length) {
		frm.wms_drilldown_warehouse = null;
		return;
	}
	$panel.attr("data-item-code", item);
	frm.wms_drilldown_warehouse = null;
	$panel.find("#wms_drilldown_title").html(
		item
			? `${__("Item")} <strong>${wms_esc(item)}</strong> — ${__("click a warehouse in Stock Levels above")}`
			: __("Click a warehouse in Stock Levels above")
	);
	wms_hide_stats($panel);
	$panel
		.find("#wms_drilldown_body")
		.html(
			wms_message_html(
				"👆",
				__("Main Warehouse only"),
				__("Click Main Warehouse in Stock Levels above to view WMS location and carton detail. Other stores show ERP totals only.")
			)
		);
}

function wms_warehouse_from_click($a) {
	const data_name = ($a.attr("data-name") || "").trim();
	if (data_name) {
		return data_name;
	}
	const text = ($a.text() || "").trim();
	// Legacy ItemDashboard links: warehouse label only (e.g. "Main Warehouse - MAATC").
	if (text.includes(" - ")) {
		return text;
	}
	return "";
}

async function wms_load_drilldown(frm, warehouse_name) {
	const item_code = frm.doc.item_code;
	if (!item_code || !warehouse_name) {
		return;
	}

	const $panel = wms_find_panel(frm);
	if (!$panel.length) {
		return;
	}
	$panel.attr("data-item-code", item_code);

	$panel
		.find("#wms_drilldown_title")
		.html(
			`${__("Item")} <strong>${wms_esc(item_code)}</strong> · ${__("Warehouse")} <strong>${wms_esc(warehouse_name)}</strong>`
		);

	if (!wms_is_main_warehouse(warehouse_name)) {
		frm.wms_drilldown_warehouse = null;
		wms_hide_stats($panel);
		$panel
			.find("#wms_drilldown_body")
			.html(
				wms_message_html(
					"ℹ️",
					__("No bin detail for this store"),
					__("WMS location/carton breakdown is only shown for Main Warehouse.")
				)
			);
		return;
	}

	const generation = frm.wms_drilldown_generation || 0;
	frm.wms_drilldown_warehouse = warehouse_name;

	wms_hide_stats($panel);
	$panel.find("#wms_drilldown_body").html(wms_loading_html(__("Loading bin / carton stock…")));

	try {
		const resp = await frappe.call({
			method: "printechs_wms.api.wms_stock_drilldown.get_item_location_carton_balance",
			args: {
				item_code,
				warehouse: warehouse_name,
				company: frm.doc.company || null,
				limit: 500,
			},
		});

		if ((frm.wms_drilldown_generation || 0) !== generation) {
			return;
		}
		if (frm.doc.item_code !== item_code) {
			return;
		}
		if (frm.wms_drilldown_warehouse !== warehouse_name) {
			return;
		}
		if (!$panel.length || $panel.attr("data-item-code") !== item_code) {
			return;
		}

		const rows = resp.message && resp.message.rows ? resp.message.rows : [];

		if (!rows.length) {
			wms_hide_stats($panel);
			$panel
				.find("#wms_drilldown_body")
				.html(
					wms_message_html(
						"📭",
						__("No WMS stock in this warehouse"),
						__("ERP bin may show qty while WMS has no location/carton rows yet, or stock is zero everywhere.")
					)
				);
			return;
		}

		const meta = {
			wms_totals: resp.message.wms_totals,
			erp_bin: resp.message.erp_bin,
			source_note: resp.message.source_note,
		};
		wms_render_stats($panel, rows, meta);
		$panel.find("#wms_drilldown_body").html(wms_render_drilldown_table(rows));
	} catch (err) {
		if ((frm.wms_drilldown_generation || 0) !== generation) {
			return;
		}
		console.error(err);
		wms_hide_stats($panel);
		$panel
			.find("#wms_drilldown_body")
			.html(
				wms_message_html(
					"⚠️",
					__("Could not load WMS stock"),
					__("Check browser console and ERP error log, then try again.")
				)
			);
	}
}

function wms_bind_stock_tab_clicks(frm) {
	frm.$wrapper
		.find(
			'.form-tabs .nav-link[data-fieldname="inventory_section"], .form-tabs .nav-link[data-fieldname="dashboard_tab"]'
		)
		.off("click.wms_drilldown")
		.on("click.wms_drilldown", () => {
			wms_bump_drilldown_generation(frm);
			wms_teardown_drilldown_panel(frm);
		});
}

function wms_on_stock_tab_activate(frm) {
	if (frm.is_new()) {
		return;
	}
	wms_install_main_warehouse_sort_hook(frm);
	wms_bump_drilldown_generation(frm);
	wms_teardown_drilldown_panel(frm);
	frm.wms_drilldown_item_code = frm.doc.item_code;
	frm.trigger("wms_attach_stock_levels_drilldown");
}

function wms_sync_drilldown_with_current_item(frm) {
	const current = (frm.doc.item_code || "").trim();
	const panel_item = wms_find_panel(frm).attr("data-item-code") || "";
	if (panel_item && panel_item.trim() !== current) {
		wms_on_stock_tab_activate(frm);
		return true;
	}
	return false;
}

function wms_bind_warehouse_clicks(frm, $scope) {
	$scope.off("click.wms-wh");
	$scope.on("click.wms-wh", 'a[data-type="warehouse"]', async (e) => {
		const warehouse_name = wms_warehouse_from_click($(e.currentTarget));
		if (!warehouse_name) {
			return;
		}
		e.preventDefault();
		e.stopPropagation();
		await wms_load_drilldown(frm, warehouse_name);
	});

	// Older ERPNext ItemDashboard: warehouse link without data-type / data-name.
	$scope.off("click.wms-wh-legacy");
	$scope.on("click.wms-wh-legacy", ".dashboard-list-item a", async (e) => {
		const $a = $(e.currentTarget);
		if ($a.attr("data-type") === "warehouse") {
			return;
		}
		if ($a.closest(".btn, button").length) {
			return;
		}
		const warehouse_name = wms_warehouse_from_click($a);
		if (!warehouse_name) {
			return;
		}
		e.preventDefault();
		e.stopPropagation();
		await wms_load_drilldown(frm, warehouse_name);
	});
}

function wms_find_attach_anchor(frm) {
	const mode = wms_stock_layout_mode(frm);
	const $scope = wms_stock_levels_host(frm);

	if (mode === "inventory") {
		let $anchor = $scope.find(".result").first();
		if ($anchor.length) {
			return { $scope, $anchor };
		}
		$anchor = $scope.find("#stock-levels-placeholder").first();
		if ($anchor.length) {
			return { $scope, $anchor };
		}
	}

	// Legacy Dashboard tab: "Stock Levels" section above the widget.
	const $dash = wms_dashboard_scope(frm);
	const $title = $dash
		.find("h3, h4, div")
		.filter(function () {
			return ($(this).text() || "").trim() === "Stock Levels";
		})
		.first();
	if ($title.length) {
		const $block = $title.closest(
			".frappe-card, .form-dashboard-section, .section-body, .widget, .form-section"
		);
		if ($block.length) {
			return { $scope: $dash, $anchor: $block };
		}
	}

	let $anchor = $scope.find(".result").first();
	if (!$anchor.length) {
		$anchor = $scope;
	}
	return { $scope, $anchor };
}

frappe.ui.form.on("Item", {
	refresh(frm) {
		wms_ensure_drilldown_styles();
		wms_bind_stock_tab_clicks(frm);
		wms_bump_drilldown_generation(frm);
		wms_teardown_drilldown_panel(frm);

		if (frm.is_new()) {
			return;
		}

		frm.wms_drilldown_item_code = frm.doc.item_code;
		wms_install_main_warehouse_sort_hook(frm);

		if (wms_is_stock_tab_active(frm)) {
			wms_on_stock_tab_activate(frm);
		}

		setTimeout(() => {
			if (wms_is_stock_tab_active(frm)) {
				wms_sync_drilldown_with_current_item(frm);
			}
		}, 400);
		setTimeout(() => {
			if (wms_is_stock_tab_active(frm)) {
				wms_sync_drilldown_with_current_item(frm);
			}
		}, 1200);
	},

	on_tab_change(frm) {
		if (wms_is_stock_tab_active(frm)) {
			wms_on_stock_tab_activate(frm);
		} else {
			wms_teardown_drilldown_panel(frm);
		}
	},

	onload(frm) {
		wms_ensure_drilldown_styles();
		wms_bump_drilldown_generation(frm);
		wms_teardown_drilldown_panel(frm);
		frm.wms_drilldown_item_code = frm.doc.item_code;
	},

	wms_attach_stock_levels_drilldown(frm) {
		if (frm.wms_drilldown_timer) {
			clearInterval(frm.wms_drilldown_timer);
			frm.wms_drilldown_timer = null;
		}

		const expected_item = (frm.doc.item_code || "").trim();
		let attempts = 0;
		const max_attempts = 60;

		frm.wms_drilldown_timer = setInterval(() => {
			attempts++;

			if ((frm.doc.item_code || "").trim() !== expected_item) {
				clearInterval(frm.wms_drilldown_timer);
				frm.wms_drilldown_timer = null;
				return;
			}

			const { $scope, $anchor } = wms_find_attach_anchor(frm);

			const has_rows =
				$scope.find("a[data-type='warehouse']").length > 0 ||
				$scope.find(".dashboard-list-item").length > 0;

			if (!has_rows && attempts < max_attempts) {
				return;
			}

			wms_sort_main_warehouse_last($scope);

			$scope.find(WMS_DRILLDOWN_PANEL_SEL).remove();

			const panel = $(wms_panel_shell_html(expected_item));
			$anchor.after(panel);
			wms_reset_drilldown_panel(frm);
			wms_bind_warehouse_clicks(frm, $scope);

			clearInterval(frm.wms_drilldown_timer);
			frm.wms_drilldown_timer = null;
		}, 200);
	},
});

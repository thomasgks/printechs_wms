app_name = "printechs_wms"
app_title = "Printechs WMS"
app_publisher = "printechs"
app_description = "Printechs WMS"
app_email = "info@printechs.com"
app_license = "mit"

# Apps
# ------------------

# required_apps = []

# Each item in the list will be shown as an app in the apps page
# add_to_apps_screen = [
# 	{
# 		"name": "printechs_wms",
# 		"logo": "/assets/printechs_wms/logo.png",
# 		"title": "Printechs WMS",
# 		"route": "/printechs_wms",
# 		"has_permission": "printechs_wms.api.permission.has_app_permission"
# 	}
# ]

# Includes in <head>
# ------------------

# include js, css files in header of desk.html
# app_include_css = "/assets/printechs_wms/css/printechs_wms.css"
# app_include_js = "/assets/printechs_wms/js/printechs_wms.js"

# include js, css files in header of web template
# web_include_css = "/assets/printechs_wms/css/printechs_wms.css"
# web_include_js = "/assets/printechs_wms/js/printechs_wms.js"

# include custom scss in every website theme (without file extension ".scss")
# website_theme_scss = "printechs_wms/public/scss/website"

# include js, css files in header of web form
# webform_include_js = {"doctype": "public/js/doctype.js"}
# webform_include_css = {"doctype": "public/css/doctype.css"}

# include js in page
# page_js = {"page" : "public/js/file.js"}

# include js in doctype views
# doctype_js = {"doctype" : "public/js/doctype.js"}
# doctype_list_js = {"doctype" : "public/js/doctype_list.js"}
# doctype_tree_js = {"doctype" : "public/js/doctype_tree.js"}
# doctype_calendar_js = {"doctype" : "public/js/doctype_calendar.js"}

# Svg Icons
# ------------------
# include app icons in desk
# app_include_icons = "printechs_wms/public/icons.svg"

# Home Pages
# ----------

# application home page (will override Website Settings)
# home_page = "login"

# website user home page (by Role)
# role_home_page = {
# 	"Role": "home_page"
# }

# Generators
# ----------

# automatically create page for each record of this doctype
# website_generators = ["Web Page"]

# Jinja
# ----------

# add methods and filters to jinja environment
# jinja = {
# 	"methods": "printechs_wms.utils.jinja_methods",
# 	"filters": "printechs_wms.utils.jinja_filters"
# }

# Installation
# ------------

# before_install = "printechs_wms.install.before_install"
after_install = "printechs_wms.setup_warehouse_user.setup_warehouse_user_master"
after_migrate = [
	"printechs_wms.patches.repair_wms_integration_settings_doctype.execute",
	"printechs_wms.patches.hide_duplicate_item_wms_stock_levels_fields.execute",
	"printechs_wms.patches.update_wms_asn_naming_series_default.execute",
	"printechs_wms.patches.disable_wms_asn_import_client_script.execute",
	"printechs_wms.patches.backfill_wms_created_on_timestamps.execute",
	"printechs_wms.patches.ensure_wms_erp_connection_custom_fields.execute",
	"printechs_wms.patches.relocate_wms_links_to_connections_tab.execute",
	"printechs_wms.patches.sync_wms_asn_connections_tab_layout.execute",
	"printechs_wms.patches.backfill_wms_erp_connection_links.execute",
]
# after_install = "printechs_wms.install.after_install"

# Uninstallation
# ------------

# before_uninstall = "printechs_wms.uninstall.before_uninstall"
# after_uninstall = "printechs_wms.uninstall.after_uninstall"

# Integration Setup
# ------------------
# To set up dependencies/integrations with other apps
# Name of the app being installed is passed as an argument

# before_app_install = "printechs_wms.utils.before_app_install"
# after_app_install = "printechs_wms.utils.after_app_install"

# Integration Cleanup
# -------------------
# To clean up dependencies/integrations with other apps
# Name of the app being uninstalled is passed as an argument

# before_app_uninstall = "printechs_wms.utils.before_app_uninstall"
# after_app_uninstall = "printechs_wms.utils.after_app_uninstall"

# Desk Notifications
# ------------------
# See frappe.core.notifications.get_notification_config

# notification_config = "printechs_wms.notifications.get_notification_config"

# Permissions
# -----------
# Permissions evaluated in scripted ways

# permission_query_conditions = {
# 	"Event": "frappe.desk.doctype.event.event.get_permission_query_conditions",
# }
#
# has_permission = {
# 	"Event": "frappe.desk.doctype.event.event.has_permission",
# }

# DocType Class
# ---------------
# Override standard doctype classes

# override_doctype_class = {
# 	"ToDo": "custom_app.overrides.CustomToDo"
# }

# Document Events
# ---------------
# Hook on document methods and events

doc_events = {
    "Purchase Receipt": {
        "on_submit": "printechs_wms.api.asn_partial_purchase_receipt.on_purchase_receipt_submit",
        "on_cancel": "printechs_wms.api.asn_partial_purchase_receipt.on_purchase_receipt_cancel",
    },
    "Stock Entry": {
        "validate": "printechs_wms.api.stock_entry_wms_hooks.validate_stock_entry_wms_policy",
        "on_submit": "printechs_wms.api.wms_floor_erp_sync.on_stock_entry_submit_trim_wms_floor",
        "before_cancel": "printechs_wms.api.stock_entry_wms_hooks.before_stock_entry_cancel",
        "on_cancel": "printechs_wms.api.stock_entry_wms_hooks.on_stock_entry_cancel",
    },
    "Item": {
        "before_save": "printechs_wms.api.item.update_custom_wms_modified",
    },
    "Warehouse": {
        "before_save": "printechs_wms.api.warehouse.update_custom_wms_modified",
    },
    "User": {
        "before_save": "printechs_wms.api.user.update_custom_wms_modified",
    },
    "Has Role": {
        "after_insert": "printechs_wms.api.user.touch_user_wms_modified_from_has_role",
        "on_trash": "printechs_wms.api.user.touch_user_wms_modified_from_has_role",
    },
}

doctype_js = {
  "Item": "public/js/item_wms_stock_drilldown.js",
  "Stock Entry": "public/js/stock_entry_wms_restrict.js",
  "WMS ASN": "public/js/wms_asn_import.js",
  "WMS Transfer Order": "public/js/wms_transfer_order.js",
  "WMS Integration Settings": "public/js/wms_integration_settings.js",
  "WMS Stock Ledger Entry": "public/js/wms_stock_ledger_entry.js",
  # WMS Cycle Count Batch: desk buttons via Client Script "WMS Cycle Count Batch" (synced from public/js).
}

doctype_list_js = {
  "WMS Stock Ledger Entry": "public/js/wms_stock_ledger_entry_list.js",
}


# Scheduled Tasks
# ---------------

# scheduler_events = {
# 	"all": [
# 		"printechs_wms.tasks.all"
# 	],
# 	"daily": [
# 		"printechs_wms.tasks.daily"
# 	],
# 	"hourly": [
# 		"printechs_wms.tasks.hourly"
# 	],
# 	"weekly": [
# 		"printechs_wms.tasks.weekly"
# 	],
# 	"monthly": [
# 		"printechs_wms.tasks.monthly"
# 	],
# }

# Testing
# -------

# before_tests = "printechs_wms.install.before_tests"

# Overriding Methods
# ------------------------------
#
# override_whitelisted_methods = {
# 	"frappe.desk.doctype.event.event.get_events": "printechs_wms.event.get_events"
# }
#
# each overriding function accepts a `data` argument;
# generated from the base implementation of the doctype dashboard,
# along with any modifications made in other Frappe apps
# override_doctype_dashboards = {
# 	"Task": "printechs_wms.task.get_dashboard_data"
# }

# exempt linked doctypes from being automatically cancelled
#
# auto_cancel_exempted_doctypes = ["Auto Repeat"]

# Ignore links to specified DocTypes when deleting documents
# -----------------------------------------------------------

# ignore_links_on_delete = ["Communication", "ToDo"]

# Request Events
# ----------------
# before_request = ["printechs_wms.utils.before_request"]
# after_request = ["printechs_wms.utils.after_request"]

# Job Events
# ----------
# before_job = ["printechs_wms.utils.before_job"]
# after_job = ["printechs_wms.utils.after_job"]

# User Data Protection
# --------------------

# user_data_fields = [
# 	{
# 		"doctype": "{doctype_1}",
# 		"filter_by": "{filter_by}",
# 		"redact_fields": ["{field_1}", "{field_2}"],
# 		"partial": 1,
# 	},
# 	{
# 		"doctype": "{doctype_2}",
# 		"filter_by": "{filter_by}",
# 		"partial": 1,
# 	},
# 	{
# 		"doctype": "{doctype_3}",
# 		"strict": False,
# 	},
# 	{
# 		"doctype": "{doctype_4}"
# 	}
# ]

# Authentication and authorization
# --------------------------------

# auth_hooks = [
# 	"printechs_wms.auth.validate"
# ]

# Automatically update python controller files with type annotations for this app.
# export_python_type_annotations = True

# default_log_clearing_doctypes = {
# 	"Logging DocType Name": 30  # days to retain logs
# }

# Translation
# ------------
# List of apps whose translatable strings should be excluded from this app's translations.
# ignore_translatable_strings_from = []
fixtures = [
    {
        "dt": "Custom Field",
        "filters": [
            ["module", "=", "Printechs WMS"]
        ]
    },
    {"dt": "Workspace", "filters": [
            ["module", "=", "Printechs WMS"]
        ]},
    {
        "dt": "Property Setter",
        "filters": [
            ["module", "=", "Printechs WMS"]
        ]
    },
    {
        "dt": "Client Script",
        "filters": [
            ["module", "=", "Printechs WMS"]
        ]
    },
    {
        "dt": "Server Script",
        "filters": [
            ["module", "=", "Printechs WMS"]
        ]
    }

]


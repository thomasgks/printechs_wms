# -*- coding: utf-8 -*-
"""Run WMS vs ERP Stock Variance inline (disable Prepared Report + auto-queue)."""

from __future__ import annotations

import frappe


def execute():
    name = "WMS vs ERP Stock Variance"
    if not frappe.db.exists("Report", name):
        return

    frappe.db.set_value(
        "Report",
        name,
        {
            "prepared_report": 0,
            "disable_prepared_report_automation": 1,
        },
        update_modified=False,
    )

    if frappe.db.exists("DocType", "Prepared Report"):
        frappe.db.sql(
            """
            UPDATE `tabPrepared Report`
            SET status = 'Cancelled'
            WHERE report_name = %s AND status IN ('Queued', 'Started', 'Pending')
            """,
            (name,),
        )

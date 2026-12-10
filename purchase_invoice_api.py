"""Payloads for the Business Central purchase API shared by DocFlow vendors."""

PURCHASE_INVOICE_API = "PVORA/VendorInvoiceAutomation/v2.0"


def purchase_header_payload(vendor_name, invoice_number, document_date):
    return {
        "Document_Type": "Invoice",
        "Vendor_Name": vendor_name,
        "Vendor_Invoice_No": invoice_number,
        "Document_Date": document_date,
    }


def purchase_line_payload(document_no, line_no, line_type, account_no, description, quantity, unit_cost):
    return {
        "Document_Type": "Invoice",
        "Document_No": document_no,
        "Line_No": line_no,
        "Type": line_type,
        "No": account_no,
        "Description": description,
        "Quantity": float(quantity),
        "Direct_Unit_Cost": float(unit_cost),
    }

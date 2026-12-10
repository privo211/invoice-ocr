"""Create or recover a Citron draft in the configured Business Central sandbox."""

from decimal import Decimal, InvalidOperation
from fcntl import LOCK_EX, flock
from hashlib import sha256
import logging
from os import fstat
import re
from urllib.parse import quote
from uuid import UUID

import requests

from purchase_invoice_api import PURCHASE_INVOICE_API, purchase_header_payload, purchase_line_payload


logger = logging.getLogger(__name__)

CITRON_LOCATION_CODE = "THOROLD"
CITRON_PURCHASER_CODE = "ANNAH"
CITRON_TAX_GROUP_CODE = "SUPPLIES"
CITRON_DIMENSIONS = {"DEPARTMENT": "ADM-GEN", "VENDOR": "SUPPLIES"}
CITRON_VENDOR_NAME = "Citron Hygiene Canada Inc."


class CitronDraftError(Exception):
    """A problem the pilot can explain without exposing credentials or API payloads."""


def _quoted(value):
    return "'" + value.replace("'", "''") + "'"


def _check_response(response, operation):
    status = response.status_code
    if status < 300:
        return response

    try:
        code = response.json()["error"]["code"]
    except (ValueError, KeyError, TypeError):
        code = None
    if not isinstance(code, str) or not re.fullmatch(r"[A-Za-z][A-Za-z0-9_.-]{0,79}", code):
        code = "unknown"
    logger.warning(
        "Citron Business Central request failed while %s (HTTP %s, code %s)", operation, status, code,
    )

    if status == 401:
        hint = "Sign out of DocFlow, then sign in again."
    elif status == 403:
        hint = "Check your permissions in the Business Central sandbox."
    else:
        hint = "Check the invoice and sandbox setup before retrying."
    raise CitronDraftError(f"Business Central returned HTTP {status} while {operation}. {hint}")


def _attach_pdf(call, invoice_id, name, source):
    matches = call("GET", f"purchaseInvoices({invoice_id})/documentAttachments", operation="checking for the source PDF", params={
        "$filter": f"fileName eq {_quoted(name)}",
    }).json()["value"]
    if len(matches) > 1:
        raise CitronDraftError("Multiple copies of the source attachment exist. Review them on the invoice.")
    if matches and matches[0]["byteSize"] > 0:
        if matches[0]["byteSize"] != fstat(source.fileno()).st_size:
            raise CitronDraftError("The invoice already has a different copy of the source PDF.")
        return
    if not matches:
        matches = [call("POST", "documentAttachments", operation="creating the attachment", json={
            "parentId": str(invoice_id), "parentType": "Purchase Invoice", "fileName": name,
        }).json()]
    attachment_id = UUID(matches[0]["id"])
    call("PATCH", f"documentAttachments({attachment_id})/attachmentContent", operation="uploading the source PDF", data=source, headers={
        "Content-Type": "application/pdf", "If-Match": "*",
    })


def _write_state(path, value):
    temporary = path.with_suffix(".tmp")
    temporary.write_text(value, encoding="ascii")
    temporary.replace(path)


def _location_id(call):
    locations = call("GET", "locations", operation="looking up the invoice location", params={
        "$filter": f"code eq {_quoted(CITRON_LOCATION_CODE)}",
        "$select": "id",
        "$top": 2,
    }).json()["value"]
    if len(locations) != 1:
        raise CitronDraftError(f"Location {CITRON_LOCATION_CODE} could not be resolved in the sandbox.")
    return str(UUID(locations[0]["id"]))


def _apply_dimensions(call, line_id):
    endpoint = f"purchaseInvoiceLines({line_id})/dimensionSetLines"
    for code, value in CITRON_DIMENSIONS.items():
        operation = f"setting line dimension {code} to {value}"
        rows = call("GET", endpoint, operation="reading the line dimensions").json()["value"]
        existing = next((row for row in rows if row["code"] == code), None)
        if existing is None:
            call("POST", endpoint, operation=operation, json={"code": code, "valueCode": value})
        elif existing["valueCode"] != value:
            call("PATCH", f"{endpoint}({UUID(existing['id'])})", operation=operation,
                 headers={"If-Match": existing["@odata.etag"]}, json={"valueCode": value})


def _purchase_lines(call, endpoint):
    response = call("GET", endpoint, operation="reading the purchase lines", params={"$top": 2}).json()
    lines = response["value"]
    if len(lines) > 1 or response.get("@odata.nextLink"):
        raise CitronDraftError("Business Central returned multiple purchase lines. Review them before retrying.")
    return lines


def _ensure_service_line(call, draft, account_no, invoice, location_id):
    draft_id = UUID(draft["id"])
    endpoint = f"purchaseInvoices({draft_id})/purchaseInvoiceLines"
    lines = _purchase_lines(call, endpoint)
    service = {
        "lineType": "Account",
        "lineObjectNumber": account_no,
        "description": invoice["description"],
        "quantity": float(Decimal(invoice.get("quantity", "1"))),
        "unitCost": float(Decimal(invoice.get("unit_cost", invoice["subtotal"]))),
    }
    coding = {
        "locationId": location_id,
        "discountPercent": 0,
        "taxCode": CITRON_TAX_GROUP_CODE,
    }
    if not lines:
        call("POST", "PurchaseLines", api_version=PURCHASE_INVOICE_API, operation="creating the Citron service line",
             json=purchase_line_payload(draft["number"], 10000, "G/L Account", account_no,
                                        service["description"], service["quantity"], service["unitCost"]))
        lines = _purchase_lines(call, endpoint)
        if not lines:
            raise CitronDraftError("Business Central did not return the created service line.")
    line = lines[0]
    if line.get("lineType") != "Account" or line.get("lineObjectNumber") != account_no:
        raise CitronDraftError("Business Central added an unexpected purchase line. Review it before retrying.")
    if (line.get("description") == "Building - Cleaning" and line.get("quantity") == 1
            and line.get("unitCost") == 0 and line.get("amountExcludingTax") == 0):
        # The known, unpriced template line already provides the account for this invoice.
        updates = {**service, **coding}
    elif any(line.get(field) != value for field, value in service.items()):
        raise CitronDraftError("The existing purchase line does not match this Citron invoice. Review it before retrying.")
    else:
        updates = coding
    changes = {field: value for field, value in updates.items() if line.get(field) != value}
    line_id = UUID(line["id"])
    if changes:
        call("PATCH", f"{endpoint}({line_id})", operation="applying the Citron service line coding",
             headers={"If-Match": line["@odata.etag"]}, json=changes)
    _apply_dimensions(call, line_id)
    final_lines = _purchase_lines(call, endpoint)
    if not final_lines or any(final_lines[0].get(field) != value for field, value in {**service, **coding}.items()):
        raise CitronDraftError("Business Central did not return the expected Citron service line.")


def _apply_invoice_header_fields(call, draft, invoice):
    expected = {
        "invoiceDate": invoice["invoice_date"],
        "dueDate": invoice["due_date"],
        "pricesIncludeTax": False,
        "purchaser": CITRON_PURCHASER_CODE,
    }
    changes = {field: value for field, value in expected.items() if draft.get(field) != value}
    if changes:
        call("PATCH", f"purchaseInvoices({UUID(draft['id'])})", operation="setting the Citron invoice dates, tax basis, and purchaser",
             headers={"If-Match": draft["@odata.etag"]}, json=changes)


def _ensure_header_location(call, draft, header):
    if header and header.get("Location_Code") == CITRON_LOCATION_CODE:
        return draft
    draft_id = UUID(draft["id"])
    endpoint = f"PurchaseHeaders(SystemId={draft_id},Document_Type='Invoice',No={_quoted(draft['number'])})"
    header = call("GET", endpoint, api_version=PURCHASE_INVOICE_API, operation="checking the invoice header location").json()
    if header["Location_Code"] == CITRON_LOCATION_CODE:
        return draft
    call("PATCH", endpoint, api_version=PURCHASE_INVOICE_API, operation="setting the invoice header location",
         headers={"If-Match": header["@odata.etag"]}, json={"Location_Code": CITRON_LOCATION_CODE})
    final_header = call("GET", endpoint, api_version=PURCHASE_INVOICE_API, operation="verifying the invoice header location").json()
    if final_header["Location_Code"] != CITRON_LOCATION_CODE:
        raise CitronDraftError(f"Business Central did not set the invoice header location to {CITRON_LOCATION_CODE}.")
    # Changing the header location invalidates the standard invoice's ETag.
    return call("GET", f"purchaseInvoices({draft_id})", operation="refreshing the invoice header").json()


def _ensure_draft(call, settings, invoice, source, state_path):
    state = state_path.read_text(encoding="ascii").strip() if state_path.exists() else ""
    vendor_no = settings["vendor_no"]
    created_now = not state
    location_id = None
    header = None
    if created_now:
        location_id = _location_id(call)
        vendors = call("GET", "vendors", operation="checking the Citron vendor name", params={
            "$filter": f"displayName eq {_quoted(CITRON_VENDOR_NAME)}", "$select": "number", "$top": 2,
        }).json()["value"]
        if len(vendors) != 1 or vendors[0]["number"] != vendor_no:
            raise CitronDraftError(f"The sandbox vendor name does not uniquely match Citron vendor {vendor_no}.")
        _write_state(state_path, "pending")
        payload = purchase_header_payload(CITRON_VENDOR_NAME, invoice["number"], invoice["invoice_date"])
        payload["Location_Code"] = CITRON_LOCATION_CODE
        response = call("POST", "PurchaseHeaders", api_version=PURCHASE_INVOICE_API, operation=None,
                        json=payload)
        # A rejected request can be retried on this card. Unconfirmed writes stay with this upload.
        if response.status_code in (400, 401, 403, 404, 409, 422, 429):
            state_path.unlink()
        header = _check_response(response, "creating the invoice").json()
        draft_id = UUID(header["SystemId"])
        stage = "lines"
        _write_state(state_path, f"{stage}:{draft_id}")
    else:
        stage, _, recorded_id = state.partition(":")
        if stage not in {"lines", "attachment", "complete"}:
            raise CitronDraftError("Business Central did not confirm this submission. Upload the PDF again to start another invoice.")
        draft_id = UUID(recorded_id)

    draft = call("GET", f"purchaseInvoices({draft_id})", operation="checking this submission").json()
    if (draft["vendorNumber"] != vendor_no or draft["vendorInvoiceNumber"] != invoice["number"]
            or (header and draft["number"] != header["No"])):
        raise CitronDraftError(f"Business Central returned unexpected details for invoice {draft['number']}. Review the record or upload the PDF again.")
    if draft.get("status") != "Draft":
        raise CitronDraftError(f"Invoice {draft['number']} is no longer editable. Upload the PDF again to create another invoice.")
    if stage == "complete":
        return {"number": draft["number"], "resumed": True}
    if stage == "lines":
        try:
            draft = _ensure_header_location(call, draft, header)
            _apply_invoice_header_fields(call, draft, invoice)
            _ensure_service_line(call, draft, settings["account_no"], invoice, location_id or _location_id(call))
        except CitronDraftError as exc:
            raise CitronDraftError(f"Invoice {draft['number']} exists. {exc}") from exc
        _write_state(state_path, f"attachment:{draft_id}")
    try:
        _attach_pdf(call, draft_id, invoice["filename"], source)
    except CitronDraftError as exc:
        raise CitronDraftError(f"Invoice {draft['number']} exists. {exc}") from exc
    except (requests.RequestException, OSError, ValueError, KeyError, TypeError) as exc:
        raise CitronDraftError(
            f"Invoice {draft['number']} exists. The source PDF attachment could not be confirmed. "
            "Retry from this page to check or attach it to the same invoice."
        ) from exc
    draft = call("GET", f"purchaseInvoices({draft_id})", operation="checking the invoice totals").json()
    try:
        amounts_match = all(Decimal(str(draft[bc_field])) == Decimal(invoice[field]) for bc_field, field in (
            ("totalAmountExcludingTax", "subtotal"), ("totalTaxAmount", "tax"), ("totalAmountIncludingTax", "total"),
        ))
    except (KeyError, InvalidOperation):
        amounts_match = False
    dates_match = draft.get("invoiceDate") == invoice["invoice_date"] and draft.get("dueDate") == invoice["due_date"]
    if not (amounts_match and dates_match):
        logger.warning(
            "Citron invoice %s could not be matched to the review (totals match: %s, dates match: %s)",
            draft["number"], amounts_match, dates_match,
        )
    _write_state(state_path, f"complete:{draft_id}")
    return {"number": draft["number"], "resumed": not created_now}


def create_citron_draft(tenant, token, settings, invoice, pdf_path):
    scope = "\0".join((tenant, settings["environment"], settings["company"], settings["vendor_no"]))
    prefix = sha256(scope.casefold().encode()).hexdigest()[:16]
    state_path = pdf_path.with_suffix(f".{prefix}.state")
    api = f"https://api.businesscentral.dynamics.com/v2.0/{quote(tenant, safe='')}/{quote(settings['environment'], safe='')}/api"

    with pdf_path.open("rb") as source, requests.Session() as http:
        # Serialize retries of this upload across DocFlow workers.
        flock(source, LOCK_EX)
        http.headers.update({"Authorization": f"Bearer {token}", "Data-Access-Intent": "ReadWrite"})
        company_response = http.get(f"{api}/v2.0/companies", params={
            "$filter": f"name eq {_quoted(settings['company'])}",
        }, timeout=30, allow_redirects=False)
        _check_response(company_response, "looking up the sandbox company")
        companies = company_response.json()["value"]
        if len(companies) != 1:
            raise CitronDraftError("The configured Citron sandbox company could not be resolved uniquely.")
        company_path = f"companies({UUID(companies[0]['id'])})"

        def call(method, endpoint, *, operation, api_version="v2.0", **kwargs):
            response = http.request(method, f"{api}/{api_version}/{company_path}/{endpoint}",
                                    timeout=30, allow_redirects=False, **kwargs)
            return _check_response(response, operation) if operation is not None else response

        return _ensure_draft(call, settings, invoice, source, state_path)

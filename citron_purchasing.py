"""Create or recover a Citron draft in the configured Business Central sandbox."""

from decimal import Decimal, InvalidOperation
from fcntl import LOCK_EX, flock
from hashlib import sha256
import logging
import re
from urllib.parse import quote
from uuid import UUID

import requests


logger = logging.getLogger(__name__)

CITRON_LOCATION_CODE = "THOROLD"
CITRON_TAX_GROUP_CODE = "SUPPLIES"
CITRON_DIMENSIONS = {"DEPARTMENT": "ADM-GEN", "VENDOR": "SUPPLIES"}
POSTED_STATUSES = {"Open", "Paid", "Canceled", "Corrective"}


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


def _source_attachments(call, invoice_id, name):
    return call("GET", f"purchaseInvoices({invoice_id})/documentAttachments", operation="checking for the source PDF", params={
        "$filter": f"fileName eq {_quoted(name)}",
    }).json()["value"]


def _attach_pdf(call, invoice_id, invoice, pdf_path, *, legacy):
    legacy_name = f"Citron-{invoice['number']}.pdf"
    name = invoice.get("filename") or legacy_name
    matches = _source_attachments(call, invoice_id, name)
    if legacy and not matches and name != legacy_name:
        matches = _source_attachments(call, invoice_id, legacy_name)
    if len(matches) > 1:
        raise CitronDraftError("Multiple copies of the source attachment exist. Review them on the invoice.")
    if matches and matches[0]["byteSize"] > 0:
        if matches[0]["byteSize"] != pdf_path.stat().st_size:
            raise CitronDraftError("The invoice already has a different copy of the source PDF.")
        return
    if not matches:
        matches = [call("POST", "documentAttachments", operation="creating the attachment", json={
            "parentId": str(invoice_id), "parentType": "Purchase Invoice", "fileName": name,
        }).json()]
    attachment_id = UUID(matches[0]["id"])
    with pdf_path.open("rb") as source:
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


def _ensure_service_line(call, draft_id, account_no, invoice, location_id):
    endpoint = f"purchaseInvoices({draft_id})/purchaseInvoiceLines"
    lines = _purchase_lines(call, endpoint)
    payload = {
        "lineType": "Account",
        "lineObjectNumber": account_no,
        "description": invoice["description"],
        "locationId": location_id,
        "quantity": float(Decimal(invoice.get("quantity", "1"))),
        "unitCost": float(Decimal(invoice.get("unit_cost", invoice["subtotal"]))),
        "discountPercent": 0,
        "taxCode": CITRON_TAX_GROUP_CODE,
    }
    if not lines:
        line = call("POST", endpoint, operation="creating the Citron service line", json={"sequence": 10000, **payload}).json()
    else:
        line = lines[0]
        if any(line.get(field) != payload[field] for field in ("lineType", "lineObjectNumber")):
            raise CitronDraftError("Business Central added an unexpected purchase line. Review it before retrying.")
        if line.get("description") == "Building - Cleaning" and line.get("quantity") == 1 and (
            line.get("unitCost") == 0 and line.get("amountExcludingTax") == 0
        ):
            # Reuse the vendor's unpriced template line when BC inserts it on the new invoice.
            changes = {field: value for field, value in payload.items() if line.get(field) != value}
            line_id = UUID(line["id"])
            line = call("PATCH", f"{endpoint}({line_id})", operation="filling the Citron template line",
                        headers={"If-Match": line["@odata.etag"]}, json=changes).json()
        elif any(line.get(field) != value for field, value in payload.items()):
            raise CitronDraftError("The existing purchase line does not match this Citron invoice. Review it before retrying.")
    _apply_dimensions(call, UUID(line["id"]))
    final_lines = _purchase_lines(call, endpoint)
    if not final_lines or any(final_lines[0].get(field) != value for field, value in payload.items()):
        raise CitronDraftError("Business Central did not return the expected Citron service line.")


def _recorded_invoice_id(state):
    stage, separator, value = state.partition(":")
    if separator and stage not in {"lines", "attachment", "complete"}:
        return None
    try:
        return UUID(value if separator else stage)
    except ValueError:
        return None


def _verified_invoice(call, invoice_id):
    response = call("GET", f"purchaseInvoices({invoice_id})", operation=None)
    invoice = None if response.status_code == 404 else _check_response(response, "verifying the invoice number").json()
    if invoice and invoice.get("status") in POSTED_STATUSES:
        return invoice

    # The standard API reads an aggregate. Check the same purchase header that Kamterter uses.
    headers = call("GET", "PurchaseHeaders", api_version="PVORA/VendorInvoiceAutomation/v2.0",
                   operation="verifying the unposted purchase header", params={
                       "$filter": f"SystemId eq {invoice_id}", "$select": "SystemId,No",
                   }).json()["value"]
    if not headers:
        if invoice:
            if invoice.get("status") not in {"Draft", "In Review"}:
                raise CitronDraftError(f"Business Central could not verify the status of invoice {invoice['number']}.")
            logger.warning("Citron invoice %s is still in the API but its purchase header is missing", invoice["number"])
        return None
    if (invoice is None or len(headers) != 1 or UUID(headers[0]["SystemId"]) != invoice_id
            or headers[0]["No"] != invoice["number"]):
        raise CitronDraftError("Business Central returned conflicting purchase invoice records. Review the invoice before retrying.")
    return invoice


def _ensure_draft(call, settings, invoice, pdf_path, state_path):
    state = state_path.read_text(encoding="ascii").strip() if state_path.exists() else ""
    listed = call("GET", "purchaseInvoices", operation="checking for an existing invoice", params={
        "$filter": (f"vendorNumber eq {_quoted(settings['vendor_no'])} and "
                    f"vendorInvoiceNumber eq {_quoted(invoice['number'])}"),
        "$select": "id,status",
    }).json()
    if listed.get("@odata.nextLink"):
        raise CitronDraftError("Multiple matching invoices already exist in Business Central. Review them before continuing.")

    listed_ids = [UUID(row["id"]) for row in listed["value"]]
    recorded_id = _recorded_invoice_id(state)
    if recorded_id and recorded_id not in listed_ids:
        listed_ids.append(recorded_id)
    posted_ids = {UUID(row["id"]) for row in listed["value"] if row.get("status") in POSTED_STATUSES}
    matches = []
    for invoice_id in listed_ids:
        if verified := _verified_invoice(call, invoice_id):
            matches.append(verified)
        elif invoice_id in posted_ids:
            raise CitronDraftError("Business Central found a posted invoice but could not confirm its record. Review it before retrying.")
    if len(matches) > 1:
        raise CitronDraftError("Multiple matching invoices already exist in Business Central. Review them before continuing.")

    location_id = None
    created_now = False
    if matches:
        draft = matches[0]
        if draft["vendorNumber"] != settings["vendor_no"] or draft["vendorInvoiceNumber"] != invoice["number"]:
            raise CitronDraftError(f"Business Central invoice {draft['number']} has a different vendor or invoice reference. Review it before retrying.")
        draft_id = UUID(draft["id"])
        if state not in {str(draft_id), f"lines:{draft_id}", f"attachment:{draft_id}"}:
            return {"number": draft["number"], "existing": True, "posted": draft.get("status") in POSTED_STATUSES}
    elif state and not recorded_id:
        raise CitronDraftError("A previous submission has an unresolved result. Reconcile it in the sandbox before retrying.")
    else:
        location_id = _location_id(call)
        _write_state(state_path, "pending")
        response = call("POST", "purchaseInvoices", operation=None, json={
            "vendorNumber": settings["vendor_no"],
            "vendorInvoiceNumber": invoice["number"],
            "invoiceDate": invoice["invoice_date"],
            "dueDate": invoice["due_date"],
            "pricesIncludeTax": False,
        })
        # A timeout or server error could arrive after the draft committed. Keep the marker in that case.
        if response.status_code in (400, 401, 403, 404, 409, 422, 429):
            state_path.unlink()
        draft = _check_response(response, "creating the invoice").json()
        draft_id = UUID(draft["id"])
        state = f"lines:{draft_id}"
        _write_state(state_path, state)
        created_now = True

    if draft.get("status") != "Draft":
        return {"number": draft["number"], "existing": True, "posted": draft.get("status") in POSTED_STATUSES}
    if state == f"lines:{draft_id}":
        try:
            _ensure_service_line(call, draft_id, settings["account_no"], invoice, location_id or _location_id(call))
        except CitronDraftError as exc:
            raise CitronDraftError(f"Invoice {draft['number']} exists. {exc}") from exc
        _write_state(state_path, f"attachment:{draft_id}")
    try:
        _attach_pdf(call, draft_id, invoice, pdf_path, legacy=state == str(draft_id))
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
    return {"number": draft["number"], "existing": False, "resumed": not created_now}


def create_citron_draft(tenant, token, settings, invoice, pdf_path):
    scope = "\0".join((tenant, settings["environment"], settings["company"], settings["vendor_no"]))
    prefix = sha256(scope.casefold().encode()).hexdigest()[:16]
    state_path = pdf_path.parent / f"{prefix}-{invoice['number']}.state"
    api = f"https://api.businesscentral.dynamics.com/v2.0/{quote(tenant, safe='')}/{quote(settings['environment'], safe='')}/api"

    with state_path.with_suffix(".lock").open("a") as lock, requests.Session() as http:
        # DocFlow's local upload directory is shared by its worker processes.
        flock(lock, LOCK_EX)
        http.headers.update({"Authorization": f"Bearer {token}"})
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

        return _ensure_draft(call, settings, invoice, pdf_path, state_path)

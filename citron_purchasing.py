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


def _attach_pdf(call, invoice_id, invoice_number, pdf_path):
    name = f"Citron-{invoice_number}.pdf"
    matches = call("GET", f"purchaseInvoices({invoice_id})/documentAttachments", operation="checking for the source PDF", params={
        "$filter": f"fileName eq {_quoted(name)}",
    }).json()["value"]
    if len(matches) > 1:
        raise CitronDraftError("Multiple copies of the source attachment exist. Review them on the invoice.")
    if matches and matches[0]["byteSize"] > 0:
        if matches[0]["byteSize"] != pdf_path.stat().st_size:
            raise CitronDraftError("The invoice already has a different copy of the source PDF.")
        return
    if not matches:
        matches = [call("POST", "documentAttachments", operation="creating the attachment", json={
            "parentId": invoice_id, "parentType": "Purchase Invoice", "fileName": name,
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


def _ensure_draft(call, settings, invoice, pdf_path, state_path):
    state = state_path.read_text(encoding="ascii") if state_path.exists() else ""
    matches = call("GET", "purchaseInvoices", operation="checking for an existing invoice", params={
        "$filter": (f"vendorNumber eq {_quoted(settings['vendor_no'])} and "
                    f"vendorInvoiceNumber eq {_quoted(invoice['number'])}"),
        "$top": 2,
    }).json()["value"]
    if len(matches) > 1:
        raise CitronDraftError("Multiple matching invoices already exist in Business Central. Review them before continuing.")

    if matches:
        draft = matches[0]
        if state != str(UUID(draft["id"])):
            return {"number": draft["number"], "existing": True}
    elif state:
        raise CitronDraftError("A previous submission has an unresolved result. Reconcile it in the sandbox before retrying.")
    else:
        locations = call("GET", "locations", operation="looking up the invoice location", params={
            "$filter": f"code eq {_quoted(CITRON_LOCATION_CODE)}",
            "$select": "id",
            "$top": 2,
        }).json()["value"]
        if len(locations) != 1:
            raise CitronDraftError(f"Location {CITRON_LOCATION_CODE} could not be resolved in the sandbox.")
        location_id = str(UUID(locations[0]["id"]))

        _write_state(state_path, "pending")
        response = call("POST", "purchaseInvoices", operation=None, json={
            "vendorNumber": settings["vendor_no"],
            "vendorInvoiceNumber": invoice["number"],
            "invoiceDate": invoice["invoice_date"],
            "dueDate": invoice["due_date"],
            "pricesIncludeTax": False,
            "purchaseInvoiceLines": [{
                "lineType": "Account",
                "lineObjectNumber": settings["account_no"],
                "description": f"Citron Hygiene service {invoice['period_start']} to {invoice['period_end']}",
                "locationId": location_id,
                "quantity": float(Decimal(invoice.get("quantity", "1"))),
                "unitCost": float(Decimal(invoice.get("unit_cost", invoice["subtotal"]))),
                "taxCode": CITRON_TAX_GROUP_CODE,
            }],
        })
        # A timeout or server error could arrive after the draft committed. Keep the marker in that case.
        if response.status_code in (400, 401, 403, 404, 409, 422, 429):
            state_path.unlink()
        created_id = str(UUID(_check_response(response, "creating the invoice").json()["id"]))
        _write_state(state_path, created_id)
        draft = call("GET", f"purchaseInvoices({created_id})", operation="checking the new invoice", params={
            "$expand": "purchaseInvoiceLines",
        }).json()
        lines = draft.get("purchaseInvoiceLines")
        if isinstance(lines, list):
            logger.info("Citron invoice %s returned %s purchase lines immediately after creation", draft["number"], len(lines))

    if draft.get("status") != "Draft":
        return {"number": draft["number"], "existing": True}
    draft_id = str(UUID(draft["id"]))
    try:
        _attach_pdf(call, draft_id, invoice["number"], pdf_path)
    except CitronDraftError as exc:
        raise CitronDraftError(f"Invoice {draft['number']} exists. {exc}") from exc
    except (requests.RequestException, OSError, ValueError, KeyError, TypeError) as exc:
        raise CitronDraftError(
            f"Invoice {draft['number']} exists. The source PDF attachment could not be confirmed. "
            "Retry from this page to check or attach it to the same invoice."
        ) from exc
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
    return {"number": draft["number"], "existing": False}


def create_citron_draft(tenant, token, settings, invoice, pdf_path):
    scope = "\0".join((tenant, settings["environment"], settings["company"], settings["vendor_no"]))
    prefix = sha256(scope.casefold().encode()).hexdigest()[:16]
    state_path = pdf_path.parent / f"{prefix}-{invoice['number']}.state"
    api = f"https://api.businesscentral.dynamics.com/v2.0/{quote(tenant, safe='')}/{quote(settings['environment'], safe='')}/api/v2.0"

    with state_path.with_suffix(".lock").open("a") as lock, requests.Session() as http:
        # DocFlow's local upload directory is shared by its worker processes.
        flock(lock, LOCK_EX)
        http.headers.update({"Authorization": f"Bearer {token}"})
        company_response = http.get(f"{api}/companies", params={
            "$filter": f"name eq {_quoted(settings['company'])}",
        }, timeout=30, allow_redirects=False)
        _check_response(company_response, "looking up the sandbox company")
        companies = company_response.json()["value"]
        if len(companies) != 1:
            raise CitronDraftError("The configured Citron sandbox company could not be resolved uniquely.")
        company_api = f"{api}/companies({UUID(companies[0]['id'])})"

        def call(method, endpoint, *, operation, **kwargs):
            response = http.request(method, f"{company_api}/{endpoint}", timeout=30, allow_redirects=False, **kwargs)
            return _check_response(response, operation) if operation is not None else response

        return _ensure_draft(call, settings, invoice, pdf_path, state_path)

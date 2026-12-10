"""Extract a single Citron Hygiene invoice from a text PDF."""

from datetime import date, datetime
from decimal import Decimal, ROUND_HALF_UP
import re

import fitz


CITRON_VENDOR_NO = "12444"
CITRON_GL_ACCOUNT_NO = "608300"

DATE = r"(\d{2}/\d{2}/\d{4})"
NUMBER = r"(?:\d{1,3}(?:,\d{3})+|\d+)"
MONEY = rf"\$?[ \t]*({NUMBER}\.\d{{2}})"


def citron_service_description(invoice):
    start = date.fromisoformat(invoice["period_start"])
    end = date.fromisoformat(invoice["period_end"])
    return f"Citron - Hygiene Disposal Service {start:%m/%d/%Y} to {end:%m/%d/%Y}"


def _service_quantity_and_cost(page, subtotal):
    table = re.search(
        r"\bQuantity[ \t]+Unit Price[ \t]+Total Amount[ \t]*\n(.*?)^[ \t]*Total before taxes\b",
        page, re.IGNORECASE | re.MULTILINE | re.DOTALL,
    )
    rows = re.findall(
        rf"[ \t]{{2,}}({NUMBER}(?:\.\d+)?)[ \t]+{MONEY}[ \t]+{MONEY}[ \t]*$",
        table[1] if table else "", re.MULTILINE,
    )
    if len(rows) != 1:
        # Preserve the single G/L line when the PDF only provides a usable subtotal.
        return "1", str(subtotal)

    quantity, unit_cost, line_amount = (Decimal(value.replace(",", "")) for value in rows[0])
    calculated = (quantity * unit_cost).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    if quantity <= 0 or calculated != line_amount or line_amount != subtotal:
        raise ValueError("The Citron service line does not match the invoice subtotal. Check the quantity and unit price on the PDF.")
    return str(quantity), str(unit_cost)


def extract_citron_invoice(pdf_bytes):
    try:
        with fitz.open(stream=pdf_bytes, filetype="pdf") as pdf:
            pages = [page.get_text(sort=True) for page in pdf]
    except (RuntimeError, ValueError) as exc:
        raise ValueError("Open the Citron PDF and check that it is readable and unlocked.") from exc

    text = "\n".join(pages)
    if not re.search(r"citronhygiene\.com|citron\s+hygiene", text, re.IGNORECASE):
        raise ValueError("The PDF could not be identified as a Citron Hygiene invoice.")
    numbers = set(re.findall(r"\bInvoice(?:[ \t]*#)?[ \t]*:[ \t]*(INV\d{1,17})\b", text, re.IGNORECASE))
    if len({number.upper() for number in numbers}) != 1:
        raise ValueError("The PDF must contain one Citron invoice number.")

    def field(label, pattern):
        match = re.search(pattern, pages[0], re.IGNORECASE | re.MULTILINE)
        if not match:
            raise ValueError(f"Could not read the {label} from the Citron PDF.")
        return match.groups()

    def as_date(value):
        try:
            return datetime.strptime(value, "%d/%m/%Y").date()
        except ValueError as exc:
            raise ValueError("A printed date is invalid. Check the dates on the Citron PDF.") from exc

    invoice_date, = field("invoice date", rf"Invoice Date(?: \(dd/mm/yyyy\))?:[ \t]*{DATE}")
    due_date, = field("due date", rf"Due Date(?: \(dd/mm/yyyy\))?:[ \t]*{DATE}")
    start, end = field("billing period", rf"Invoice Period(?: \(dd/mm/yyyy\))?:[ \t]*{DATE}[ \t]+to[ \t]+{DATE}")
    subtotal, = field("subtotal", rf"^[ \t]*Invoice total before taxes[ \t]*{MONEY}[ \t]*$")
    tax, = field("GST/HST", rf"^[ \t]*GST/HST[^\n]*?[ \t]+{MONEY}[ \t]*$")
    total, = field("invoice total", rf"^[ \t]*Total Invoice Amount[ \t]*{MONEY}[ \t]*$")
    subtotal, tax, total = (Decimal(value.replace(",", "")) for value in (subtotal, tax, total))
    invoice_date, due_date, start, end = map(as_date, (invoice_date, due_date, start, end))
    if subtotal <= 0 or subtotal + tax != total or due_date < invoice_date or end < start:
        raise ValueError("Check the billing dates and totals on the Citron PDF before creating a draft.")
    quantity, unit_cost = _service_quantity_and_cost(pages[0], subtotal)

    return {
        "number": numbers.pop().upper(),
        "invoice_date": invoice_date.isoformat(),
        "due_date": due_date.isoformat(),
        "period_start": start.isoformat(),
        "period_end": end.isoformat(),
        "quantity": quantity,
        "unit_cost": unit_cost,
        "subtotal": str(subtotal),
        "tax": str(tax),
        "total": str(total),
    }

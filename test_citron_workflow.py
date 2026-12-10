"""Exercise the Citron upload and draft workflow with no live network access."""

from io import BytesIO
import json
import re
from uuid import uuid4

import fitz
import pytest
import requests

from test_lot_creation_fields import app_module, _authenticated_client


COMPANY_ID = "11111111-1111-1111-1111-111111111111"
LOCATION_ID = "22222222-2222-2222-2222-222222222222"


def invoice_pdf(total="123.06", line_amount="108.90", number="INV12345"):
    with fitz.open() as pdf:
        pdf.new_page().insert_text((60, 60), "\n".join([
            "Citron Hygiene Canada Inc.", f"INVOICE: {number}", f"Invoice #: {number}",
            "Invoice Date (dd/mm/yyyy): 01/12/2026    Due Date (dd/mm/yyyy): 31/12/2026",
            "Invoice Period (dd/mm/yyyy): 01/12/2026 to 31/12/2026",
            "Description        Quantity  Unit Price  Total Amount",
            f"Hygiene Service    6         18.15       {line_amount}",
            "Total before taxes                             $108.90",
            "Invoice total before taxes                     108.90",
            "GST/HST                   77452 1926 RT0001    14.16",
            f"Total Invoice Amount                           ${total}",
        ]))
        return pdf.tobytes()


class Sandbox:
    def __init__(self):
        self.invoices = {}
        self.header_locations = {}
        self.header_location_patches = []
        self.default_header_location = None
        self.posted_invoices = []
        self.invoice_count = 0
        self.lines = {}
        self.dimensions = {}
        self.attachments = {}
        self.pdfs = {}
        self.invoice = None
        self.attachment = None
        self.pdf = None
        self.create_calls = []
        self.fail_attachment = False
        self.fail_creation = False
        self.creation_rejection = None
        self.location_available = True
        self.default_line = None
        self.fail_vendor_dimension = False

    def post_invoice(self):
        self.invoice["status"] = "Paid"
        self.posted_invoices.append(self.invoices.pop(self.invoice["id"]))

    def purchase_api(self, method, endpoint, **kwargs):
        data = kwargs.get("json")
        if endpoint == "PurchaseHeaders" and method == "POST":
            self.create_calls.append(data)
            if self.fail_creation:
                raise requests.Timeout("Unconfirmed creation")
            if self.creation_rejection:
                status, code = self.creation_rejection
                return self.response(status, {"error": {"code": code, "message": "Private error detail"}})
            assert data["Document_Type"] == "Invoice" and data["Vendor_Name"] == "Citron Hygiene Canada Inc."
            assert data["Location_Code"] == "THOROLD"
            invoice_id = str(uuid4())
            self.header_locations[invoice_id] = self.default_header_location or data["Location_Code"]
            self.invoice_count += 1
            self.invoice = self.invoices[invoice_id] = {
                "vendorNumber": "12444", "vendorInvoiceNumber": data["Vendor_Invoice_No"],
                "number": f"PI-{99 + self.invoice_count}", "id": invoice_id, "status": "Draft",
                "invoiceDate": "2026-12-02", "dueDate": "2026-12-15", "pricesIncludeTax": True, "purchaser": "OTHER",
                "totalAmountExcludingTax": 0, "totalTaxAmount": 0, "totalAmountIncludingTax": 0,
                "@odata.etag": 'W/"header"',
            }
            self.lines[invoice_id] = []
            if self.default_line:
                line_id = str(uuid4())
                self.lines[invoice_id].append({"id": line_id, "@odata.etag": 'W/"line"', **self.default_line})
                self.dimensions[line_id] = {
                    "DEPARTMENT": {"code": "DEPARTMENT", "valueCode": "ADM-GEN", "id": str(uuid4())},
                    "VENDOR": {"code": "VENDOR", "valueCode": "SERVICE", "id": str(uuid4()), "@odata.etag": 'W/"vendor"'},
                }
            return self.response(201, {"SystemId": invoice_id, "No": self.invoice["number"],
                                       "Location_Code": self.header_locations[invoice_id]})
        header_key = re.fullmatch(r"PurchaseHeaders\(SystemId=([^,]+),Document_Type='Invoice',No='([^']+)'\)", endpoint)
        if header_key:
            invoice_id, number = header_key.groups()
            invoice = self.invoices[invoice_id]
            assert invoice["number"] == number
            if method == "PATCH":
                assert kwargs["headers"] == {"If-Match": 'W/"purchase-header"'}
                self.header_location_patches.append(data)
                self.header_locations[invoice_id] = data["Location_Code"]
                invoice["@odata.etag"] = 'W/"header-location-updated"'
                return self.response(204, {})
            assert method == "GET"
            return self.response(200, {"Location_Code": self.header_locations[invoice_id], "@odata.etag": 'W/"purchase-header"'})
        if endpoint == "PurchaseLines" and method == "POST":
            assert data["Document_Type"] == "Invoice" and data["Type"] == "G/L Account" and data["Line_No"] == 10000
            invoice_id, = (key for key, invoice in self.invoices.items() if invoice["number"] == data["Document_No"])
            assert not self.lines[invoice_id]
            assert self.header_locations[invoice_id] == "THOROLD"
            line_id = str(uuid4())
            self.lines[invoice_id].append({
                "id": line_id, "sequence": data["Line_No"], "lineType": "Account", "lineObjectNumber": data["No"],
                "description": data["Description"], "quantity": data["Quantity"], "unitCost": data["Direct_Unit_Cost"],
                "@odata.etag": 'W/"line"',
            })
            self.dimensions[line_id] = {}
            return self.response(201, {"SystemId": line_id})
        raise AssertionError(f"Unexpected purchase API request: {method} {endpoint}")

    def request(self, method, url, **kwargs):
        assert kwargs["allow_redirects"] is False
        if "/Sandbox-Citron/api/PVORA/VendorInvoiceAutomation/v2.0/" in url:
            return self.purchase_api(method, url.split(f"companies({COMPANY_ID})/", 1)[1], **kwargs)
        assert "/Sandbox-Citron/api/v2.0/" in url
        data = kwargs.get("json")
        if method == "GET" and url.endswith("/companies"):
            assert kwargs["params"] == {"$filter": "name eq 'Demo Canada'"}
            return self.response(200, {"value": [{"id": COMPANY_ID}]})
        endpoint = url.split(f"companies({COMPANY_ID})/", 1)[1]
        if method == "GET" and endpoint == "locations":
            assert kwargs["params"]["$filter"] == "code eq 'THOROLD'"
            return self.response(200, {"value": [{"id": LOCATION_ID}] if self.location_available else []})
        if method == "GET" and endpoint == "vendors":
            assert kwargs["params"]["$filter"] == "displayName eq 'Citron Hygiene Canada Inc.'"
            return self.response(200, {"value": [{"number": "12444"}]})
        line_path = re.fullmatch(r"purchaseInvoices[(]([^)]+)[)]/purchaseInvoiceLines(?:[(]([^)]+)[)])?", endpoint)
        if line_path:
            invoice_id, line_id = line_path.groups()
            lines = self.lines[invoice_id]
            if method == "GET":
                return self.response(200, {"value": lines})
            assert method == "PATCH" and kwargs["headers"] == {"If-Match": 'W/"line"'}
            assert data["locationId"] == LOCATION_ID and data["taxCode"] == "SUPPLIES"
            line, = lines
            assert line["id"] == line_id
            line.update(data)
            self.invoices[invoice_id].update(totalAmountExcludingTax=108.90, totalTaxAmount=14.16, totalAmountIncludingTax=123.06)
            return self.response(200, line)
        dimension_path = re.fullmatch(r"purchaseInvoiceLines\(([^)]+)\)/dimensionSetLines(?:\(([^)]+)\))?", endpoint)
        if dimension_path:
            line_id, dimension_id = dimension_path.groups()
            dimensions = self.dimensions[line_id]
            if method == "GET":
                return self.response(200, {"value": list(dimensions.values())})
            if self.fail_vendor_dimension and data["valueCode"] == "SUPPLIES":
                return self.response(500, {})
            if method == "POST":
                assert data["code"] not in dimensions
                dimension = dimensions[data["code"]] = {"id": str(uuid4()), **data}
            else:
                assert method == "PATCH" and kwargs["headers"] == {"If-Match": 'W/"vendor"'}
                dimension = dimensions["VENDOR"]
                assert dimension["id"] == dimension_id
                dimension.update(data)
            return self.response(201 if method == "POST" else 200, dimension)
        invoice_path = re.fullmatch(r"purchaseInvoices\(([^)]+)\)(/documentAttachments)?", endpoint)
        if invoice_path:
            invoice_id, related = invoice_path.groups()
            if not related:
                invoice = self.invoices.get(invoice_id)
                if method == "PATCH":
                    assert kwargs["headers"] == {"If-Match": invoice["@odata.etag"]}
                    invoice.update(data)
                return self.response(200, invoice) if invoice else self.response(404, {})
            assert method == "GET"
            match = re.fullmatch(r"fileName eq '((?:[^']|'')+)'", kwargs["params"]["$filter"])
            assert match
            filename = match[1].replace("''", "'")
            return self.response(200, {"value": [row for row in self.attachments.values()
                                                  if row["parentId"] == invoice_id and row["fileName"] == filename]})
        if method == "POST" and endpoint == "documentAttachments":
            invoice_id = data["parentId"]
            assert data["parentType"] == "Purchase Invoice"
            assert data["fileName"].lower().endswith(".pdf")
            assert all(row["parentId"] != invoice_id for row in self.attachments.values())
            attachment_id = str(uuid4())
            self.attachment = self.attachments[attachment_id] = {**data, "id": attachment_id, "byteSize": 0}
            return self.response(201, self.attachment)
        attachment_path = re.fullmatch(r"documentAttachments\(([^)]+)\)/attachmentContent", endpoint)
        if method == "PATCH" and attachment_path:
            if self.fail_attachment:
                return self.response(500, {})
            attachment = self.attachments[attachment_path[1]]
            self.pdf = self.pdfs[attachment["parentId"]] = kwargs["data"].read()
            attachment["byteSize"] = len(self.pdf)
            return self.response(204, {})
        raise AssertionError(f"Unexpected sandbox request: {method} {url}")

    @staticmethod
    def response(status, body):
        response = requests.Response()
        response.status_code = status
        response._content = json.dumps(body).encode()
        return response


@pytest.fixture
def pilot(app_module, monkeypatch, tmp_path):
    monkeypatch.setattr(app_module, "BC_ENV_DEFAULT", "Sandbox-Citron")
    monkeypatch.setattr(app_module, "BC_COMPANY", "Demo%20Canada")
    app_module.app.config["UPLOAD_FOLDER"] = tmp_path
    sandbox = Sandbox()

    def sandbox_request(http, method, url, **kwargs):
        assert http.headers["Authorization"] == "Bearer refreshed-token"
        assert http.headers["Data-Access-Intent"] == "ReadWrite"
        return sandbox.request(method, url, **kwargs)

    monkeypatch.setattr(requests.Session, "request", sandbox_request)
    return _authenticated_client(app_module, monkeypatch), sandbox


def review(client, pdf, filename="citron.pdf"):
    response = client.post("/", data={"vendor": "citron", "pdfs": (BytesIO(pdf), filename)})
    assert response.status_code == 200
    html = response.get_data(as_text=True)
    assert "INV12345" in html and "$123.06" in html
    assert "$18.15" in html
    assert "Citron - Hygiene Disposal Service 12/01/2026 to 12/31/2026" in html
    assert 'class="table table-bordered table-hover align-middle"' in html
    assert 'class="btn btn-success create-invoice-btn">Create Purchase Invoice</button>' in html
    assert "Demo Canada" not in html
    assert 'aria-label="Purchase invoice INV12345"' in html
    assert 'name="invoice_date" class="form-control" type="date" value="2026-12-01"' in html
    return re.search(r'name="review_token" value="([^"]+)"', html)[1]


def test_create_invoice_and_retry_same_upload(pilot, caplog):
    client, sandbox = pilot
    pdf = invoice_pdf()
    assert 'value="citron"' in client.get("/").get_data(as_text=True)
    filename = "Citron's facture – décembre.PDF"
    token = review(client, pdf, filename)
    assert not sandbox.create_calls
    response = client.post("/citron/create-draft", data={"review_token": token, "due_date": "2027-01-04"})
    assert response.status_code == 200
    html = response.get_data(as_text=True)
    assert "BC Purchase Invoice #: PI-100" in html
    assert 'class="btn btn-secondary" disabled>Invoice Created</button>' in html
    assert "alert-success" not in html and "alert-warning" not in html
    assert "simulated" not in html.lower() and "preview" not in html.lower()
    assert "could not be matched to the review" not in caplog.text
    assert sandbox.pdf == pdf and sandbox.attachment["fileName"] == filename
    assert sandbox.create_calls == [{
        "Document_Type": "Invoice", "Vendor_Name": "Citron Hygiene Canada Inc.",
        "Vendor_Invoice_No": "INV12345", "Document_Date": "2026-12-01", "Location_Code": "THOROLD",
    }]
    assert sandbox.header_locations[sandbox.invoice["id"]] == "THOROLD"
    assert not sandbox.header_location_patches
    line, = sandbox.lines[sandbox.invoice["id"]]
    assert sandbox.invoice["invoiceDate"] == "2026-12-01" and sandbox.invoice["dueDate"] == "2027-01-04"
    assert sandbox.invoice["pricesIncludeTax"] is False
    assert sandbox.invoice["purchaser"] == "ANNAH"
    assert {key: value for key, value in line.items() if key not in {"id", "@odata.etag"}} == {
        "sequence": 10000, "lineType": "Account", "lineObjectNumber": "608300", "quantity": 6,
        "locationId": LOCATION_ID, "taxCode": "SUPPLIES", "unitCost": 18.15, "discountPercent": 0,
        "description": "Citron - Hygiene Disposal Service 12/01/2026 to 12/31/2026",
    }
    assert {key: row["valueCode"] for key, row in sandbox.dimensions[line["id"]].items()} == {
        "DEPARTMENT": "ADM-GEN", "VENDOR": "SUPPLIES",
    }
    response = client.post("/citron/create-draft", data={"review_token": token})
    html = response.get_data(as_text=True)
    assert "Invoice Ready" in html and "BC Purchase Invoice #: PI-100" in html
    assert len(sandbox.create_calls) == len(sandbox.attachments) == 1


def test_corrects_header_location_if_business_central_restores_its_default(pilot):
    client, sandbox = pilot
    sandbox.default_header_location = "MFX BUF"
    token = review(client, invoice_pdf())
    response = client.post("/citron/create-draft", data={"review_token": token})
    assert response.status_code == 200
    invoice_id = sandbox.invoice["id"]
    assert sandbox.header_locations[invoice_id] == "THOROLD"
    assert sandbox.header_location_patches == [{"Location_Code": "THOROLD"}]
    assert sandbox.invoice["purchaser"] == "ANNAH"
    line, = sandbox.lines[invoice_id]
    assert line["locationId"] == LOCATION_ID


def test_reuploads_create_new_invoices_with_open_and_posted_matches(pilot):
    client, sandbox = pilot
    pdf = invoice_pdf()
    for number in ("PI-100", "PI-101", "PI-102"):
        token = review(client, pdf)
        response = client.post("/citron/create-draft", data={"review_token": token})
        html = response.get_data(as_text=True)
        assert response.status_code == 200
        assert f"BC Purchase Invoice #: {number}" in html and "Invoice Created" in html
        if number == "PI-101":
            sandbox.post_invoice()
            sandbox.posted_invoices[-1]["totalAmountIncludingTax"] = 0
    assert len(sandbox.create_calls) == len(sandbox.attachments) == 3
    assert {header["vendorInvoiceNumber"] for header in [*sandbox.invoices.values(), *sandbox.posted_invoices]} == {"INV12345"}
    assert list(sandbox.pdfs.values()) == [pdf, pdf, pdf]


def test_recurring_line_is_reused_and_partial_dimension_update_can_retry(pilot):
    client, sandbox = pilot
    sandbox.default_line = {"lineType": "Account", "lineObjectNumber": "608300", "description": "Building - Cleaning",
                            "unitCost": 0, "quantity": 1, "amountExcludingTax": 0}
    sandbox.fail_vendor_dimension = True
    token = review(client, invoice_pdf())
    response = client.post("/citron/create-draft", data={"review_token": token})
    assert response.status_code == 502 and "setting line dimension VENDOR" in response.get_data(as_text=True)
    line, = sandbox.lines[sandbox.invoice["id"]]
    assert line["description"] == "Citron - Hygiene Disposal Service 12/01/2026 to 12/31/2026"
    assert not sandbox.attachments

    sandbox.fail_vendor_dimension = False
    response = client.post("/citron/create-draft", data={"review_token": token})
    assert response.status_code == 200
    assert len(sandbox.invoices) == len(sandbox.lines[sandbox.invoice["id"]]) == 1
    assert sandbox.dimensions[line["id"]]["VENDOR"]["valueCode"] == "SUPPLIES"


def test_unexpected_line_is_left_for_review(pilot):
    client, sandbox = pilot
    sandbox.default_line = {"lineType": "Account", "lineObjectNumber": "608300", "description": "Existing charge",
                            "unitCost": 18.15, "quantity": 1, "amountExcludingTax": 18.15}
    token = review(client, invoice_pdf())
    response = client.post("/citron/create-draft", data={"review_token": token})
    assert response.status_code == 502 and "does not match this Citron invoice" in response.get_data(as_text=True)
    line, = sandbox.lines[sandbox.invoice["id"]]
    assert line["description"] == "Existing charge" and not sandbox.attachments


def test_attachment_retry_keeps_the_same_draft(pilot, caplog):
    client, sandbox = pilot
    pdf = invoice_pdf()
    token = review(client, pdf)
    sandbox.fail_attachment = True
    response = client.post("/citron/create-draft", data={"review_token": token})
    assert response.status_code == 502
    assert "Invoice PI-100 exists" in response.get_data(as_text=True)
    assert sandbox.attachment["byteSize"] == 0
    sandbox.fail_attachment = False
    sandbox.invoice["totalAmountIncludingTax"] = 108.90
    response = client.post("/citron/create-draft", data={"review_token": token})
    assert response.status_code == 200
    html = response.get_data(as_text=True)
    assert "BC Purchase Invoice #: PI-100" in html and "alert-warning" not in html
    assert "Invoice Ready" in html and "Invoice Created" not in html
    assert "totals match: False" in caplog.text
    assert sandbox.pdf == pdf and len(sandbox.create_calls) == 1


def test_missing_location_does_not_create_an_invoice_or_block_retry(pilot):
    client, sandbox = pilot
    token = review(client, invoice_pdf())
    sandbox.location_available = False
    response = client.post("/citron/create-draft", data={"review_token": token})
    assert response.status_code == 502 and "Location THOROLD could not be resolved" in response.get_data(as_text=True)
    assert not sandbox.create_calls

    sandbox.location_available = True
    response = client.post("/citron/create-draft", data={"review_token": token})
    assert response.status_code == 200 and len(sandbox.create_calls) == 1


def test_uncertain_creation_affects_only_the_same_upload(pilot):
    client, sandbox = pilot
    sandbox.fail_creation = True
    token = review(client, invoice_pdf())
    assert client.post("/citron/create-draft", data={"review_token": token}).status_code == 502
    sandbox.fail_creation = False
    response = client.post("/citron/create-draft", data={"review_token": token})
    assert "did not confirm this submission" in response.get_data(as_text=True)
    assert len(sandbox.create_calls) == 1

    next_token = review(client, invoice_pdf())
    assert client.post("/citron/create-draft", data={"review_token": next_token}).status_code == 200
    assert len(sandbox.create_calls) == 2


@pytest.mark.parametrize("status, code, hint", [
    (401, "Authentication_InvalidCredentials", "Sign out of DocFlow, then sign in again."),
    (403, "Authorization_RequestDenied", "Check your permissions in the Business Central sandbox."),
])
def test_rejected_invoice_creation_explains_the_failed_step_and_allows_retry(pilot, caplog, status, code, hint):
    client, sandbox = pilot
    token = review(client, invoice_pdf())
    sandbox.creation_rejection = status, code
    response = client.post("/citron/create-draft", data={"review_token": token})
    html = response.get_data(as_text=True)
    assert response.status_code == 502
    assert f"HTTP {status} while creating the invoice" in html and hint in html
    assert f"HTTP {status}, code {code}" in caplog.text
    assert "Private error detail" not in html + caplog.text
    assert not sandbox.invoices

    sandbox.creation_rejection = None
    response = client.post("/citron/create-draft", data={"review_token": token})
    assert response.status_code == 200 and len(sandbox.invoices) == 1


def test_invalid_pdf_or_production_configuration_cannot_create(pilot, app_module, monkeypatch):
    client, sandbox = pilot
    response = client.post("/", data={"vendor": "citron", "pdfs": (BytesIO(invoice_pdf("123.99")), "citron.pdf")})
    assert response.status_code == 400
    token = review(client, invoice_pdf())
    monkeypatch.setattr(app_module, "BC_ENV_DEFAULT", "Production")
    assert 'value="citron"' not in client.get("/").get_data(as_text=True)
    assert client.post("/", data={"vendor": "citron", "pdfs": (BytesIO(invoice_pdf()), "citron.pdf")}).status_code == 503
    assert client.post("/citron/create-draft", data={"review_token": token}).status_code == 503
    assert not sandbox.create_calls


def test_citron_is_only_on_the_real_invoice_processor(pilot):
    from scripts.preview_ui import app as preview_app

    client, _ = pilot
    assert client.get("/_preview/results/citron").status_code == 404
    with preview_app.test_client() as preview:
        assert 'value="citron"' not in preview.get("/").get_data(as_text=True)
        assert preview.get("/_preview/results/citron").status_code == 404
        assert preview.post("/citron/create-draft").status_code == 404


def test_mismatched_service_line_requires_review(pilot):
    client, sandbox = pilot
    pdf = invoice_pdf(line_amount="109.00")
    response = client.post("/", data={"vendor": "citron", "pdfs": (BytesIO(pdf), "citron.pdf")})
    assert response.status_code == 400
    assert "does not match the invoice subtotal" in response.get_data(as_text=True)
    assert not sandbox.create_calls


def test_two_pdfs_get_independent_draft_actions_and_attachments(pilot):
    client, sandbox = pilot
    first, second = invoice_pdf(), invoice_pdf(number="INV67890")
    response = client.post("/", data={"vendor": "citron", "pdfs": [
        (BytesIO(first), "citron.pdf"), (BytesIO(second), "citron.pdf"),
    ]})
    assert response.status_code == 200
    html = response.get_data(as_text=True)
    assert html.count("data-citron-card") == html.count("Create Purchase Invoice") == 2
    first_token, second_token = re.findall(r'name="review_token" value="([^"]+)"', html)
    assert first_token != second_token
    assert not sandbox.create_calls

    result = client.post("/citron/create-draft", data={"review_token": second_token, "due_date": "2027-01-05"})
    assert result.status_code == 200 and "PI-100" in result.get_data(as_text=True)
    assert "INV12345" not in result.get_data(as_text=True)
    assert [call["Vendor_Invoice_No"] for call in sandbox.create_calls] == ["INV67890"]
    assert sandbox.pdf == second

    result = client.post("/citron/create-draft", data={"review_token": first_token})
    assert result.status_code == 200 and "PI-101" in result.get_data(as_text=True)
    assert [invoice["dueDate"] for invoice in sandbox.invoices.values()] == ["2027-01-05", "2026-12-31"]
    assert list(sandbox.pdfs.values()) == [second, first]


def test_unreadable_pdf_leaves_other_invoice_ready(pilot):
    client, sandbox = pilot
    response = client.post("/", data={"vendor": "citron", "pdfs": [
        (BytesIO(b"broken"), "bad.pdf"), (BytesIO(invoice_pdf()), "citron.pdf"),
    ]})
    assert response.status_code == 200
    html = response.get_data(as_text=True)
    assert "bad.pdf" in html and "check that it is readable" in html
    assert html.count("data-citron-card") == 2 and html.count("Create Purchase Invoice") == 1
    assert not sandbox.create_calls


def test_upload_limit_applies_to_the_whole_batch(pilot, app_module, monkeypatch):
    client, sandbox = pilot
    pdf = invoice_pdf()
    monkeypatch.setattr(app_module, "CITRON_MAX_UPLOAD_BYTES", len(pdf) + 1)
    response = client.post("/", data={"vendor": "citron", "pdfs": [
        (BytesIO(pdf), "first.pdf"), (BytesIO(pdf), "second.pdf"),
    ]})
    assert response.status_code == 400
    assert "25 MB or smaller in total" in response.get_data(as_text=True)
    assert not sandbox.create_calls

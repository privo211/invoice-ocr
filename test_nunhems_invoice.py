from decimal import Decimal
from importlib.util import module_from_spec, spec_from_file_location
from io import BytesIO
from pathlib import Path
import sys

import fitz
import pytest
import requests

from test_lot_creation_fields import app_module, _authenticated_client, _Response
from vendor_extractors import nunhems


def _pdf(*pages):
    with fitz.open() as doc:
        for text in pages:
            page = doc.new_page()
            if text:
                page.insert_text((40, 40), text, fontsize=10)
        return doc.tobytes()


_HEADER = "Invoice (Copy)\nInvoice Number / Date\n7212345678 / 2026-12-01\n"
_FIRST_PAGE = _HEADER + (
    "Your Order Number / Date\n91409 / 2026-09-25\nDelivery Number\n7101234567\n"
    "10\n4023456789\nONION SAMPLE PELLETED NOT SIZED\nPAIL(S) OF 500.000\nSDS\n"
    "1.000 PC\n500.000 THS\n15.379 KG\n16.499 KG\n5.69 USD / 1 THS\n2,845.00\n"
    "Segment Discount\n22.00 %\n-625.90\n"
)
_SECOND_PAGE = _HEADER + (
    "EOB Discount\n5.00 %\n-142.25\nCrop\nOnion\nSeed form\nF - PELLETED\n"
    "Seed Treatment\nD007 - FARMORE\nBatch\n0000001234\n1.000 PC\n"
    "Lot number\n4011234\nSeed count / KG\n32.512\nTotal Excl. Tax\n2,076.85 USD\n"
    "Early Payment Discount 62.31 USD for Invoice paid\n"
    "SHIPMENT NOTE 800MS\n"
)
_IMMEDIATE_TERMS = "Terms of payment\nImmediately (at invoice date) 3% discount"
_PICKING = (
    "Picking List\nOur Delivery Number* / Date\n7101234567 / 30.11.2026\n"
    "10\n4023456789\nONION SAMPLE PELLETED\nBatch\n0000001234\n1.000 PC\n"
    "Lot number\n4011234\nPhyto number\n352123\n"
)
_CERTIFICATE = (
    "Quality Certificate\nLot/Batch number\n0000001234 / 352123\n"
    "GERMINATION\nNormal seedtings\nAbnormal seedlings\nNon germinated seeds\n94%\n3%\n3%\n"
    "Remarks: None\nPHYSICAL PURITY\nPure seeds\nInert matter\nOther seeds\n99.9%\n0.1%\nTR%\n"
    "Seed Count\n32.510 seeds/kg\nStamp Date: December 1, 2026"
)


@pytest.fixture(autouse=True)
def no_live_services(monkeypatch):
    def unexpected_request(*args, **kwargs):
        pytest.fail("Nunhems verification must run offline")

    monkeypatch.setattr(requests.sessions.Session, "request", unexpected_request)
    monkeypatch.setattr(nunhems, "log_processing_event", lambda **kwargs: None)


@pytest.mark.parametrize("delivery", ["7101234567", "7199999999"])
def test_nunhems_sap_invoice_reconciles_and_matches_certificate_by_picking_delivery(monkeypatch, delivery):
    ocr_calls = []
    operation = "https://azure-test.invalid/result"
    monkeypatch.setenv("AZURE_ENDPOINT", "https://azure-test.invalid/")
    monkeypatch.setenv("AZURE_KEY", "ocr-test-key")
    monkeypatch.setattr(nunhems.time, "sleep", lambda _: None)

    def submit_ocr(url, *, data, headers, timeout):
        assert url.startswith("https://azure-test.invalid/formrecognizer/")
        assert headers["Ocp-Apim-Subscription-Key"] == "ocr-test-key"
        assert timeout == 30
        ocr_calls.append(("submit", data))
        response = _Response(202)
        response.headers = {"Operation-Location": operation}
        return response

    def poll_ocr(url, *, headers, timeout):
        assert url == operation
        assert headers == {"Ocp-Apim-Subscription-Key": "ocr-test-key"}
        assert timeout == 15
        ocr_calls.append(("poll", url))
        if len(ocr_calls) == 2:
            return _Response(200, {"status": "running"})
        return _Response(200, {
            "status": "succeeded",
            "analyzeResult": {"pages": [{"lines": [{"content": line} for line in _CERTIFICATE.splitlines()]}]},
        })

    monkeypatch.setattr(requests, "post", submit_ocr)
    monkeypatch.setattr(requests, "get", poll_ocr)
    cert = _pdf("")
    files = [
        ("nals.pdf", cert),
        ("invoice.pdf", _pdf(_FIRST_PAGE, _SECOND_PAGE)),
        ("picking.pdf", _pdf(_PICKING.replace("7101234567", delivery))),
    ]
    results = nunhems.extract_nunhems_data_from_bytes(files, [])

    assert list(results) == ["invoice.pdf"]
    item, = results["invoice.pdf"]
    assert ocr_calls == [("submit", cert), ("poll", operation), ("poll", operation)]
    assert (item["VendorInvoiceNo"], item["PurchaseOrder"]) == ("7212345678", "PO-91409")
    assert (item["VendorLotNo"], item["VendorBatchNo"]) == ("4011234", "0000001234")
    assert item["VendorVariety"] == "SAMPLE"
    assert item["TotalQuantity"] == 500
    assert Decimal(str(item["TotalPrice"])) == Decimal("2076.85")
    assert item["USD_Actual_Cost_$"] == "4.1537"
    assert item["PackageDescription"] == "500,000 SEEDS"
    assert item["SeedCount"] == 32512
    assert item["SeedSize"] == "UNSZ"
    assert item.get("GermDate") is None
    assert item["OriginCountry"] == ""
    assert "SHIPMENT NOTE" not in item["VendorItemDescription"]
    quality = tuple(item[field] for field in ("GrowerGerm", "GrowerGermDate", "Purity", "Inert"))
    expected = (94, "12/01/2026", 99.9, 0.1) if delivery == "7101234567" else (None,) * 4
    assert quality == expected


@pytest.mark.parametrize("second_page, message", [
    (None, "missing its USD subtotal"),
    (_SECOND_PAGE.replace("-142.25", "-140.25"), "line amounts do not match"),
    (_SECOND_PAGE.replace("Lot number\n4011234", "Lot number\n4011234\nLot number\n4019999"),
     "needs manual review of its price or lot details"),
])
def test_nunhems_sap_invoice_stops_on_incomplete_or_unreconciled_rows(second_page, message):
    pages = [_FIRST_PAGE, second_page] if second_page is not None else [_FIRST_PAGE]
    with pytest.raises(nunhems.NunhemsInvoiceError, match=message):
        nunhems.extract_nunhems_data_from_bytes([("invoice.pdf", _pdf(*pages))], [])


@pytest.mark.parametrize(("terms", "footer_amount", "expected_rate"), [
    (_IMMEDIATE_TERMS, "62.31", "3"),
    ("Terms of payment: Immediately (at invoice date) 3,0% discount", None, "3"),
    ("Terms of payment\nNet 30", None, None),
    ("", "62.31", None),
    (_IMMEDIATE_TERMS, "61.00", None),
    ("Terms of payment\n3% discount if prepaid, 2% discount within 10 days", None, None),
])
def test_nunhems_extracts_payment_discount_terms_separately_from_line_costs(terms, footer_amount, expected_rate):
    first_page = _FIRST_PAGE.replace("10\n4023456789", f"{terms}\n10\n4023456789")
    printed_discount = "Early Payment Discount 62.31 USD for Invoice paid\n"
    footer = f"Early Payment Discount {footer_amount} USD for Invoice paid\n" if footer_amount else ""
    second_page = _SECOND_PAGE.replace(printed_discount, footer)
    results = nunhems.extract_nunhems_data_from_bytes([("invoice.pdf", _pdf(first_page, second_page))], [])

    item, = results["invoice.pdf"]
    assert item["EarlyPaymentDiscountPercent"] == expected_rate
    assert item["TotalPrice"] == 2076.85
    assert item["USD_Actual_Cost_$"] == "4.1537"


def test_nunhems_keeps_explicit_seed_size_separate_from_variety():
    first_page = _FIRST_PAGE.replace(
        "ONION SAMPLE PELLETED NOT SIZED\nPAIL(S) OF",
        "LETTUCE SAMPLE GOLD PRIMED AND PELLETED UNTREATED\n3,00-3,50 BOX(ES) OF",
    )
    second_page = _SECOND_PAGE.replace("Onion", "Lettuce").replace("F - PELLETED", "R - PRIMED AND PELLETED")
    item, = nunhems.extract_nunhems_data_from_bytes([("invoice.pdf", _pdf(first_page, second_page))], [])["invoice.pdf"]

    assert item["VendorVariety"] == "SAMPLE GOLD"
    assert item["SeedSize"] == "3.00-3.50"


def test_nunhems_does_not_infer_seed_size_or_germ_from_a_replacement_lot():
    invoice = _pdf(_FIRST_PAGE.replace(" NOT SIZED", ""), _SECOND_PAGE)
    letter = _pdf("Test Date Confirmation\nONION\nSAMPLE\n0000004321 /\n12345678901\n96%\n2/2026")
    result = nunhems.extract_nunhems_data_from_bytes([("invoice.pdf", invoice), ("germ.pdf", letter)], [])

    item, = result["invoice.pdf"]
    assert item["SeedSize"] is None
    assert item.get("Germ") is None
    assert item.get("GermDate") is None


def test_nunhems_item_suggestion_requires_one_compatible_po_item_with_the_variety(app_module):
    match_item = app_module.find_best_bc_item_match
    description = (
        "ONION HYBRID OLOROSO FILM COATED METALAXYL-M APRON XL-LS "
        "FLUDIOXONIL MAXIM 4FS AZOXYSTROBIN DYNASTY NOT SIZED POUCH(ES) OF 100.000 SDS"
    )
    candidates = [
        {"No": "FILM-1", "Description": "OLOROSO ONION"},
        {"No": "UNT-1", "Description": "OLOROSO UNTREATED"},
        {"No": "OTHER-1", "Description": "OLOROSONE FILM COATED"},
    ]
    attributes = {"vendor": "nunhems", "variety": "OLOROSO", "vendor_treatment": "Treated"}

    assert match_item(description, candidates, **attributes) == "FILM-1"
    assert match_item(description, candidates[1:], **attributes) is None
    candidates.append({"No": "FILM-2", "Description": "OLOROSO FILM COATED"})
    assert match_item(description, candidates, **attributes) is None


def test_nunhems_keeps_invoice_numbers_separate_and_rejects_duplicate_uploads():
    first = _pdf(_FIRST_PAGE, _SECOND_PAGE)
    other_pages = [page.replace("7212345678", "7212345679") for page in (_FIRST_PAGE, _SECOND_PAGE)]
    combined = _pdf(_FIRST_PAGE, _SECOND_PAGE, *other_pages)

    results = nunhems.extract_nunhems_data_from_bytes([("invoice.pdf", combined)], [])

    assert list(results) == ["invoice.pdf (7212345678)", "invoice.pdf (7212345679)"]
    assert [rows[0]["VendorInvoiceNo"] for rows in results.values()] == ["7212345678", "7212345679"]
    with pytest.raises(nunhems.NunhemsInvoiceError, match="distinct filename"):
        nunhems.extract_nunhems_data_from_bytes([("invoice.pdf", first), ("invoice.pdf", _pdf(*other_pages))], [])
    with pytest.raises(nunhems.NunhemsInvoiceError, match="Invoice 7212345678 appears in more than one PDF"):
        nunhems.extract_nunhems_data_from_bytes([("invoice.pdf", first), ("copy.pdf", first)], [])


def test_nunhems_legacy_customs_invoice_keeps_existing_header_and_certificate_matching():
    invoice = _pdf("Invoice Number: 916123456\nCustomer P.O. Number: 91409\nNet price\n")
    customs = _pdf(
        "Consignee\nCus. P.O. 91409\nH-S Code: 12099140\nKind/variety: Onion Sample\n"
        "Package Size: 500.000 SDS\nLot Number: 12345678901 1 EA\nUSA Origin\n2.076,85\n"
    )
    certificate = _pdf(
        "Quality Certificate\nLot/Batch number: 12345678901\nNormal seedlings\n95%\n"
        "Pure seeds\n100,0% 0,0%\nDate: December 1, 2026"
    )
    packing = _pdf("Packing List\nSeed Size: Not Sized\nLot Number: 12345678901")
    results = nunhems.extract_nunhems_data_from_bytes([
        ("legacy-invoice.pdf", invoice), ("customs.pdf", customs), ("cert.pdf", certificate), ("packing.pdf", packing),
    ], [])

    item, = results["customs.pdf"]
    assert (item["VendorInvoiceNo"], item["PurchaseOrder"], item["VendorLotNo"]) == (
        "916123456", "PO-91409", "12345678901",
    )
    assert (item["GrowerGerm"], item["Purity"], item["Inert"]) == (95, 99.99, 0.01)
    assert item["SeedSize"] == "UNSZ"
    assert item["TotalPrice"] == 2076.85


def test_nunhems_upload_review_and_lot_creation_use_production(app_module, monkeypatch):
    module_spec = spec_from_file_location("nunhems_test_lookup", Path(__file__).parent / "vendor_extractors/sakata.py")
    lookups = module_from_spec(module_spec)
    module_spec.loader.exec_module(lookups)
    monkeypatch.setitem(sys.modules, "vendor_extractors.sakata", lookups)
    monkeypatch.setattr(app_module, "BC_ENV_DEFAULT", "SANDBOX-25C")
    monkeypatch.setattr(app_module, "extract_nunhems_data_from_bytes", nunhems.extract_nunhems_data_from_bytes)
    monkeypatch.setattr(app_module, "load_package_descriptions", lookups.load_package_descriptions)
    monkeypatch.setattr(app_module, "get_po_items", lookups.get_po_items)
    urls = []

    def fake_get(url, **kwargs):
        urls.append(url)
        assert kwargs["headers"]["Authorization"] in {"Bearer test-token", "Bearer refreshed-token"}
        if "/SANDBOX-25C/" in url:
            return _Response(200, {"value": [{"ItemNumber": "SANDBOX-ITEM", "No": "SANDBOX-ITEM"}]})
        assert f"/Production/ODataV4/Company('{app_module.BC_COMPANY}')/" in url
        if "/Items?$top=1" in url:
            rows = [{"No": "FIRST-ITEM"}]
        elif "/Package_Descriptions_List_Excel" in url:
            rows = [{"Package_Description": "500,000 SEEDS"}]
        elif "/Lot_Treatments_Card_" in url:
            rows = [{"Treatment_Name": "LIVE TREATMENT"}]
        elif "/FilteredItems" in url:
            rows = [{"No": "MANUAL-LIVE-ITEM", "Description": "Production item"}]
        elif "/PurchaseOrderQuery" in url:
            rows = [] if "PO-91500" in url else [{"ItemNumber": "FIRST-ITEM", "ItemDescription": "SAMPLE"}]
        elif "/ArchivePurchaseOrderQuery" in url:
            rows = [{"ItemNumber": "SECOND-ITEM", "ItemDescription": "SAMPLE"}]
        else:
            pytest.fail(f"Unexpected lookup URL {url}")
        return _Response(200, {"value": rows})

    monkeypatch.setattr(requests, "get", fake_get)
    sandbox = {"environment": "SANDBOX-25C", "company": app_module.BC_COMPANY}
    assert lookups.get_po_items("PO-91409", "test-token", **sandbox)[0]["No"] == "SANDBOX-ITEM"
    assert lookups.load_all_items(access_token="test-token", **sandbox)[0]["No"] == "SANDBOX-ITEM"
    urls.clear()
    client = _authenticated_client(app_module, monkeypatch)
    assert client.get("/").status_code == 200
    assert not urls
    other_first = _FIRST_PAGE.replace("91409", "91500").replace("7212345678", "7212345679")
    other_second = _SECOND_PAGE.replace("4011234", "4011235").replace("7212345678", "7212345679")
    first_with_terms = _FIRST_PAGE.replace("10\n4023456789", f"{_IMMEDIATE_TERMS}\n10\n4023456789")
    response = client.post("/", data={"vendor": "nunhems", "pdfs": [
        (BytesIO(_pdf(first_with_terms, _SECOND_PAGE)), "invoice.pdf"),
        (BytesIO(_pdf(other_first, other_second)), "other.pdf"),
    ]})

    assert response.status_code == 200
    html = response.get_data(as_text=True)
    assert html.count('value="FIRST-ITEM" selected') == 1
    assert html.count('value="SECOND-ITEM" selected') == 1
    assert html.count('id="bc-input-0-0"') == 1
    assert html.count('id="bc-input-1-0"') == 1
    assert "<title>Nunhems: Extracted Invoice Data (LIVE)</title>" in html
    assert "Business Central environment" not in html
    assert 'data-field="VendorBatchNo" contenteditable="true">0000001234' in html
    assert 'data-field="SeedSize" contenteditable="true">UNSZ</div>' in html
    assert "2,076.85" in html
    assert html.count('id="early-payment-') == 1
    cost_field = html.split('data-field="USD_Actual_Cost_$"', 1)[1].split("</dd>", 1)[0]
    assert 'id="early-payment-0-0"' in cost_field
    assert 'data-early-payment-discount value="3" checked>' in cost_field
    assert "Apply 3% early payment discount to this invoice" in cost_field
    assert ">Germ Date</dt>" in html
    assert ">Current Germ Date</dt>" not in html
    assert "LIVE TREATMENT" in html
    assert "/api/items?vendor=nunhems" in html
    assert "/bc-options?vendor=nunhems&po=" in html
    assert client.get("/bc-options?vendor=nunhems&po=PO-91409").get_json()[0]["No"] == "FIRST-ITEM"
    assert client.get("/api/items?vendor=nunhems").get_json()[0]["No"] == "MANUAL-LIVE-ITEM"

    def fake_post(url, **kwargs):
        urls.append(url)
        assert kwargs["headers"]["Authorization"] == "Bearer refreshed-token"
        assert kwargs["json"]["TMG_Vendor_Lot_No"] == "4011234"
        assert kwargs["json"]["TMG_Vendor_Batch_No"] == "0000001234"
        assert kwargs["json"]["TMG_Seed_Size"] == "3.00-3.50"
        assert kwargs["json"]["OriginalReceivedQty"] == 500.5
        return _Response(201, {"Lot_No": "TEST-LOT", "Item_No": "FIRST-ITEM"})

    def fake_patch(url, **kwargs):
        urls.append(url)
        assert kwargs["json"]["TMG_GrowerGermDate"] == "2026-12-01"
        return _Response(204)

    monkeypatch.setattr(requests, "post", fake_post)
    monkeypatch.setattr(requests, "patch", fake_patch)
    result = client.post("/create-lot", json={
        "vendor": "nunhems", "BCItemNo": "FIRST-ITEM", "VendorLotNo": "4011234",
        "VendorBatchLot": "0000001234", "GrowerGermDate": "12/01/2026", "TotalQuantity": "500.5",
        "SeedSize": "3.00-3.50",
    })
    assert result.get_json() == {"status": "success", "Lot_No": "TEST-LOT"}
    assert all("/Production/" in url for url in urls)
    assert any("/Items?$top=1" in url for url in urls)
    assert any("/ArchivePurchaseOrderQuery" in url for url in urls)
    assert any(url.endswith("/Lot_Info_Card") for url in urls)
    assert any("/Lot_No_Information_Card_Excel(" in url for url in urls)

    invalid_date = client.post("/create-lot", json={"vendor": "nunhems", "CurrentGermDate": "2026/12/01"})
    assert invalid_date.status_code == 400
    assert invalid_date.json["message"].startswith("Germ Date must be")

    response = client.post("/", data={
        "vendor": "nunhems", "pdfs": (BytesIO(_pdf(_FIRST_PAGE)), "incomplete.pdf"),
    })
    assert response.status_code == 422
    assert b"missing its USD subtotal" in response.data
    assert b'id="create-lots-btn"' not in response.data

    response = client.post("/", data={
        "vendor": "nunhems", "pdfs": (BytesIO(_pdf(_PICKING)), "picking.pdf"),
    })
    assert response.status_code == 422
    assert b"No Nunhems invoice lines were found" in response.data

    monkeypatch.delenv("AZURE_KEY", raising=False)
    response = client.post("/", data={"vendor": "nunhems", "pdfs": [
        (BytesIO(_pdf(_FIRST_PAGE, _SECOND_PAGE)), "invoice.pdf"),
        (BytesIO(_pdf("")), "nals.pdf"),
    ]})
    assert response.status_code == 422
    assert b"OCR could not read nals.pdf" in response.data

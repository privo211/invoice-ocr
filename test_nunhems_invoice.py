from decimal import Decimal
from importlib.util import module_from_spec, spec_from_file_location
from io import BytesIO
from pathlib import Path
import re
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
_CARROT_ROW = (
    "20\n4023456790\nCARROT SAMPLE NOT SIZED\nPAIL(S) OF 250.000 SDS\n"
    "1.000 PC\n250.000 THS\n5.00 USD / 1 THS\n1,250.00\n"
    "Batch\n0000004321\nLot number\n4011235\n"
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
_WRAPPED_SPINACH_FIRST_PAGE = _HEADER + (
    "Your Order Number / Date\n91409 / 2026-09-25\nDelivery Number\n7101234567\n"
    f"{_IMMEDIATE_TERMS}\n"
    "10\n4023456789\nSPINACH HYBRID NUN SAMPLE SPS\nSEED UNTREATED NOT SIZED\n"
    "PAPER BAG(S)\nOF 1.000.000 SDS\n12.000 PC\n12,000.000\nTHS\n160.800 KG\n162.200 KG\n"
    "530.00 USD / 1,000\nTHS\n6,360.00\nSegment Discount\n22.00 %\n-1,399.20\n"
    "Crop\nSpinach\nSeed form\nA - SEED\nSeed Treatment\nA001 - UNTREATED\n"
)
_WRAPPED_SPINACH_SECOND_PAGE = _HEADER + (
    "Batch\n0000001234\n12.000 PC\nLot number\n36120000\nSeed count / KG\n74.200\n"
    "Total Excl. Tax\n4,960.80 USD\nEarly Payment Discount 148.82 USD for Invoice paid\n"
)


def _scanned_certificate_with_stamp():
    with fitz.open(stream=_pdf(_CERTIFICATE), filetype="pdf") as source, fitz.open() as scan:
        page = scan.new_page()
        page.insert_image(page.rect, pixmap=source[0].get_pixmap())
        page.insert_text((50, 400), "Seed Shipment Release From Customs\nApproved by SICA")
        return scan.tobytes()


@pytest.fixture(autouse=True)
def no_live_services(monkeypatch):
    def unexpected_request(*args, **kwargs):
        pytest.fail("Nunhems verification must run offline")

    monkeypatch.setattr(requests.sessions.Session, "request", unexpected_request)
    monkeypatch.setattr(nunhems, "log_processing_event", lambda **kwargs: None)


def _ocr_echo_native_text(data):
    with fitz.open(stream=data, filetype="pdf") as document:
        return [[line.strip() for line in page.get_text().splitlines() if line.strip()] for page in document]


def _unexpected_ocr(data):
    pytest.fail("A readable invoice should be parsed without remote OCR")


@pytest.mark.parametrize("break_after_net_weight", [False, True])
def test_nunhems_reads_wrapped_price_fields_without_ocr(monkeypatch, break_after_net_weight):
    monkeypatch.setattr(nunhems, "_extract_text_with_azure_ocr", _unexpected_ocr)
    if break_after_net_weight:
        first, continuation = _WRAPPED_SPINACH_FIRST_PAGE.split("162.200 KG", 1)
        invoice = _pdf(first, _HEADER + "162.200 KG" + continuation, _WRAPPED_SPINACH_SECOND_PAGE)
    else:
        invoice = _pdf(_WRAPPED_SPINACH_FIRST_PAGE, _WRAPPED_SPINACH_SECOND_PAGE)

    item, = nunhems.extract_nunhems_data_from_bytes([("invoice.pdf", invoice)], [])["invoice.pdf"]

    assert (item["VendorInvoiceNo"], item["PurchaseOrder"]) == ("7212345678", "PO-91409")
    assert (item["VendorLotNo"], item["VendorBatchNo"]) == ("36120000", "0000001234")
    assert (item["VendorVariety"], item["VendorTreatment"], item["SeedSize"]) == ("NUN SAMPLE SPS", "Untreated", "UNSZ")
    assert item["TotalQuantity"] == 12000
    assert Decimal(str(item["TotalPrice"])) == Decimal("4960.80")
    assert item["USD_Actual_Cost_$"] == "0.4134"
    assert item["PackageDescription"] == "1,000,000 SEEDS"
    assert item["EarlyPaymentDiscountPercent"] == "3"


def test_nunhems_reads_inline_labels_and_extra_spaces_without_ocr(monkeypatch):
    monkeypatch.setattr(nunhems, "_extract_text_with_azure_ocr", _unexpected_ocr)
    first = (_FIRST_PAGE.replace("10\n4023456789", "10  4023456789")
             .replace("500.000 THS", "500.000  THS")
             .replace("5.69 USD / 1 THS", "5.69   USD/1  THS"))
    second = (_SECOND_PAGE.replace("Batch\n0000001234", "Batch: 0000001234")
              .replace("Lot number\n4011234", "Lot Number:  4011234")
              .replace("Total Excl. Tax\n2,076.85 USD", "Total Excl. Tax:  2,076.85  USD"))

    item, = nunhems.extract_nunhems_data_from_bytes([("invoice.pdf", _pdf(first, second))], [])["invoice.pdf"]

    assert (item["VendorLotNo"], item["VendorBatchNo"]) == ("4011234", "0000001234")
    assert item["TotalQuantity"] == 500
    assert item["TotalPrice"] == 2076.85


def test_nunhems_reconciles_quantity_printed_below_flattened_price_row(monkeypatch):
    monkeypatch.setattr(nunhems, "_extract_text_with_azure_ocr", _unexpected_ocr)
    first = _WRAPPED_SPINACH_FIRST_PAGE.replace(
        "12.000 PC\n12,000.000\nTHS\n160.800 KG\n162.200 KG\n530.00 USD / 1,000\nTHS\n6,360.00",
        "12.000 PC 160.800 KG 162.200 KG 530.00 USD / 1,000 THS 6,360.00\n12,000.000 THS",
    )
    second = _WRAPPED_SPINACH_SECOND_PAGE.replace(
        "Batch\n0000001234\n12.000 PC\nLot number\n36120000", "Batch: 0000001234 Lot number: 36120000",
    )
    item, = nunhems.extract_nunhems_data_from_bytes([("invoice.pdf", _pdf(first, second))], [])["invoice.pdf"]

    assert (item["VendorLotNo"], item["VendorBatchNo"]) == ("36120000", "0000001234")
    assert (item["TotalQuantity"], item["TotalPrice"]) == (12000, 4960.80)
    assert item["PackageDescription"] == "1,000,000 SEEDS"


@pytest.mark.parametrize("review_mode", [False, True])
def test_nunhems_reads_missing_native_price_with_ocr(monkeypatch, review_mode):
    ocr_calls = []

    def ocr(data):
        ocr_calls.append(data)
        with fitz.open(stream=data, filetype="pdf") as submitted:
            if len(submitted) == 1:
                assert "ONION SAMPLE" in submitted[0].get_text()
                return [_FIRST_PAGE.splitlines()]
        return [_FIRST_PAGE.splitlines(), _SECOND_PAGE.splitlines()]

    monkeypatch.setattr(nunhems, "_extract_text_with_azure_ocr", ocr)
    first = _FIRST_PAGE.replace("2,845.00\n", "")
    issues = [] if review_mode else None
    results = nunhems.extract_nunhems_data_from_bytes([("invoice.pdf", _pdf(first, _SECOND_PAGE))], [], issues=issues)
    item, = results["invoice.pdf"]

    assert len(ocr_calls) == 1
    assert item["TotalPrice"] == 2076.85
    assert item["VendorLotNo"] == "4011234"
    assert not issues


@pytest.mark.parametrize(("known", "conflicting"), [
    ("4011234", "4011235"),
    ("0000001234", "0000001235"),
    ("91409", "91500"),
], ids=["lot", "batch", "PO"])
def test_nunhems_rejects_ocr_price_repair_that_changes_known_identity(monkeypatch, known, conflicting):
    ocr_calls = []

    def ocr(data):
        ocr_calls.append(data)
        return [page.replace(known, conflicting).splitlines() for page in (_FIRST_PAGE, _SECOND_PAGE)]

    monkeypatch.setattr(nunhems, "_extract_text_with_azure_ocr", ocr)
    first = _FIRST_PAGE.replace("2,845.00\n", "")
    invoice = _pdf(first, _SECOND_PAGE)

    with pytest.raises(nunhems.NunhemsInvoiceError, match=r"OCR (?:returned a different|conflicts with)"):
        nunhems.extract_nunhems_data_from_bytes([("invoice.pdf", invoice)], [])

    assert len(ocr_calls) == 1


def test_nunhems_rejects_ocr_price_repair_that_changes_readable_subtotal(monkeypatch):
    ocr_second = _SECOND_PAGE.replace("-142.25", "-141.25").replace("2,076.85", "2,077.85")
    monkeypatch.setattr(nunhems, "_extract_text_with_azure_ocr", lambda _: [
        _FIRST_PAGE.splitlines(), ocr_second.splitlines(),
    ])
    first = _FIRST_PAGE.replace("2,845.00\n", "")

    with pytest.raises(nunhems.NunhemsInvoiceError, match="OCR returned a different USD subtotal"):
        nunhems.extract_nunhems_data_from_bytes([("invoice.pdf", _pdf(first, _SECOND_PAGE))], [])


@pytest.mark.parametrize("combine_with_native_invoice", [False, True])
def test_nunhems_uses_ocr_for_scanned_certificate_even_with_text_stamp(monkeypatch, combine_with_native_invoice):
    ocr_calls = []
    certificate_lines = _CERTIFICATE.replace(
        "Lot/Batch number\n0000001234 / 352123", "Lot/Batch\nnumber:\n0000001234 /\n36120000",
    ).splitlines()

    def ocr(data):
        ocr_calls.append(data)
        with fitz.open(stream=data, filetype="pdf") as submitted:
            assert "Approved by SICA" in submitted[-1].get_text()
            return [[] for _ in range(len(submitted) - 1)] + [certificate_lines]

    monkeypatch.setattr(nunhems, "_extract_text_with_azure_ocr", ocr)
    invoice = _pdf(_WRAPPED_SPINACH_FIRST_PAGE, _WRAPPED_SPINACH_SECOND_PAGE)
    letter = _pdf(
        "Order Number: 7000123456\nDelivery Number: 7101234560\nTest Date Confirmation\n"
        "SPS\nNUN SAMPLE\n0000001234\n/ 36120000\n94%\n08/2026"
    )
    certificate = _scanned_certificate_with_stamp()
    if combine_with_native_invoice:
        with fitz.open(stream=invoice, filetype="pdf") as bundle, fitz.open(stream=certificate, filetype="pdf") as scan:
            bundle.insert_pdf(scan)
            invoice = bundle.tobytes()
    documents = [("invoice.pdf", invoice), ("germ.pdf", letter)]
    if not combine_with_native_invoice:
        documents.append(("nals.pdf", certificate))
    result = nunhems.extract_nunhems_data_from_bytes(documents, [])

    item, = result["invoice.pdf"]
    assert len(ocr_calls) == 1
    assert (item["GrowerGerm"], item["GrowerGermDate"], item["Purity"], item["Inert"]) == (94, "12/01/2026", 99.9, 0.1)
    assert (item["Germ"], item["GermDate"]) == (94, "08/01/2026")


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


@pytest.mark.parametrize("first_page, second_page, message", [
    (_FIRST_PAGE, None, "missing its USD subtotal"),
    (_FIRST_PAGE, _SECOND_PAGE.replace("-142.25", "-140.25"), "line amounts do not match"),
    (_FIRST_PAGE, _SECOND_PAGE.replace("Lot number\n4011234", "Lot number\n4011234\nLot number\n4019999"),
     "conflicting lot numbers"),
    (_FIRST_PAGE.replace("2,845.00\n", "2,845.00\n1 PC\n500 THS\n7.00 USD / 1 THS\n3,500.00\n"),
     _SECOND_PAGE, "price rows"),
    (_FIRST_PAGE.replace("5.69 USD / 1 THS", "5.70 USD / 1 THS"), _SECOND_PAGE, "line amount"),
    (_FIRST_PAGE, _SECOND_PAGE.replace("EOB Discount", "Your Order Number / Date: 91500 / 2026-09-25\nEOB Discount"),
     "conflicting customer PO numbers"),
    (_FIRST_PAGE, _SECOND_PAGE.replace("2,076.85 USD", "2,076.85 USD\nTotal Excl. Tax 2,077.85 USD"),
     "conflicting USD subtotals"),
], ids=[
    "missing-page", "subtotal-mismatch", "conflicting-lots", "ambiguous-price", "price-mismatch",
    "conflicting-po", "conflicting-subtotals",
])
def test_nunhems_sap_invoice_stops_on_incomplete_or_unreconciled_rows(monkeypatch, first_page, second_page, message):
    monkeypatch.setattr(nunhems, "_extract_text_with_azure_ocr", _ocr_echo_native_text)
    pages = [first_page, second_page] if second_page is not None else [first_page]
    with pytest.raises(nunhems.NunhemsInvoiceError, match=message):
        nunhems.extract_nunhems_data_from_bytes([("invoice.pdf", _pdf(*pages))], [])


@pytest.mark.parametrize(
    ("first_page", "second_page", "item_key", "issue_detail"),
    [
        (_FIRST_PAGE.replace("2,845.00\n", ""), _SECOND_PAGE, "TotalPrice", "line amount"),
        (_FIRST_PAGE.replace("5.69 USD / 1 THS", "5.70 USD / 1 THS"), _SECOND_PAGE, "TotalPrice", "does not match"),
        (_FIRST_PAGE.replace("500.000 THS\n", ""), _SECOND_PAGE, "TotalQuantity", "positive quantity"),
        (_FIRST_PAGE, _SECOND_PAGE.replace("Lot number\n4011234", "Lot number\n4011234\nLot number\n4019999"),
         "VendorLotNo", "conflicting lot numbers"),
        (_FIRST_PAGE, _SECOND_PAGE.replace("Batch\n0000001234\n", ""), "VendorBatchNo", "readable batch number"),
        (_FIRST_PAGE.replace("Your Order Number / Date\n91409 / 2026-09-25\n", ""), _SECOND_PAGE,
         "PurchaseOrder", "readable customer PO number"),
    ],
    ids=["missing-price", "price-mismatch", "missing-quantity", "conflicting-lot", "missing-batch", "missing-po"],
)
def test_nunhems_returns_readable_fields_for_review(monkeypatch, first_page, second_page, item_key, issue_detail):
    monkeypatch.setattr(nunhems, "_extract_text_with_azure_ocr", _ocr_echo_native_text)
    issues = []
    result = nunhems.extract_nunhems_data_from_bytes([("invoice.pdf", _pdf(first_page, second_page))], [], issues=issues)
    item, = result["invoice.pdf"]

    assert item["VendorInvoiceNo"] == "7212345678"
    assert item["VendorItemNumber"] == "4023456789"
    assert item["VendorItemDescription"].startswith("ONION SAMPLE")
    assert any(item["VendorInvoiceNo"] in issue and issue_detail in issue for issue in issues)
    assert item[item_key] in (None, "")
    if item_key in {"TotalPrice", "TotalQuantity"}:
        assert item["USD_Actual_Cost_$"] in (None, "")
    if item_key != "TotalPrice":
        assert item["TotalPrice"] == 2076.85
    if item_key != "TotalQuantity":
        assert item["TotalQuantity"] == 500
    if item_key != "VendorLotNo":
        assert item["VendorLotNo"] == "4011234"
    if item_key != "VendorBatchNo":
        assert item["VendorBatchNo"] == "0000001234"


def test_nunhems_keeps_good_lot_with_incomplete_lot_on_same_invoice(monkeypatch):
    monkeypatch.setattr(nunhems, "_extract_text_with_azure_ocr", _ocr_echo_native_text)
    first = _FIRST_PAGE.replace("2,845.00\n", "")
    second = _SECOND_PAGE.replace("Total Excl. Tax\n2,076.85 USD", f"{_CARROT_ROW}Total Excl. Tax\n3,326.85 USD")
    result = nunhems.extract_nunhems_data_from_bytes([("invoice.pdf", _pdf(first, second))], [], issues=[])
    incomplete, complete = result["invoice.pdf"]

    assert (incomplete["VendorLotNo"], complete["VendorLotNo"]) == ("4011234", "4011235")
    assert incomplete["TotalPrice"] is None
    assert (complete["TotalQuantity"], complete["TotalPrice"], complete["USD_Actual_Cost_$"]) == (250, 1250, "5.0000")


def test_nunhems_does_not_attach_unidentified_lot_across_a_missing_page(monkeypatch):
    monkeypatch.setattr(nunhems, "_extract_text_with_azure_ocr", _ocr_echo_native_text)
    first = _FIRST_PAGE.replace(_HEADER, f"{_HEADER}Page: 1 / 3\n")
    third = (
        f"{_HEADER}Page: 3 / 3\nBatch\n0000009999\nLot number\n4099999\n"
        f"{_CARROT_ROW}Total Excl. Tax\n4,326.85 USD\n"
    )
    issues = []
    result = nunhems.extract_nunhems_data_from_bytes([("invoice.pdf", _pdf(first, third))], [], issues=issues)
    incomplete, complete = result["invoice.pdf"]

    assert incomplete["VendorItemNumber"] == "4023456789"
    assert not incomplete["VendorLotNo"]
    assert not incomplete["VendorBatchNo"]
    assert incomplete["TotalPrice"] is None
    assert (complete["VendorLotNo"], complete["VendorBatchNo"], complete["TotalPrice"]) == ("4011235", "0000004321", 1250)
    assert any("missing" in issue and "page" in issue for issue in issues)


def test_nunhems_partial_review_does_not_take_conflicting_ocr_values(monkeypatch):
    ocr_pages = [_FIRST_PAGE.splitlines(), _SECOND_PAGE.replace("4011234", "4019999").splitlines()]
    monkeypatch.setattr(nunhems, "_extract_text_with_azure_ocr", lambda _: ocr_pages)
    first = _FIRST_PAGE.replace("2,845.00\n", "")
    issues = []
    result = nunhems.extract_nunhems_data_from_bytes([("invoice.pdf", _pdf(first, _SECOND_PAGE))], [], issues=issues)
    item, = result["invoice.pdf"]

    assert item["VendorLotNo"] == "4011234"
    assert item["TotalPrice"] is None
    assert any("line amount" in issue for issue in issues)


def test_nunhems_keeps_reconciled_invoices_when_unrelated_pdfs_fail(monkeypatch):
    def ocr(data):
        pages = _ocr_echo_native_text(data)
        if not any(pages):
            raise RuntimeError("OCR returned no readable text")
        return pages

    monkeypatch.setattr(nunhems, "_extract_text_with_azure_ocr", ocr)
    good = _pdf(_FIRST_PAGE, _SECOND_PAGE)
    incomplete = _pdf(_FIRST_PAGE.replace("7212345678", "7212345679"))
    issues = []
    results = nunhems.extract_nunhems_data_from_bytes([
        ("broken-certificate.pdf", _pdf("")), ("incomplete.pdf", incomplete), ("invoice.pdf", good),
    ], [], issues=issues)

    assert list(results) == ["incomplete.pdf", "invoice.pdf"]
    item, = results["invoice.pdf"]
    assert item["VendorInvoiceNo"] == "7212345678"
    partial, = results["incomplete.pdf"]
    assert partial["VendorInvoiceNo"] == "7212345679"
    assert partial["VendorLotNo"] is None and partial["VendorBatchNo"] is None
    assert any("7212345679" in issue and "missing its USD subtotal" in issue for issue in issues)
    assert any("broken-certificate.pdf" in issue and "OCR could not read" in issue for issue in issues)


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


@pytest.mark.parametrize("batch_and_lot", ["0000004321 /\n4011234", "0000001234 /\n12345678901"])
def test_nunhems_does_not_infer_seed_size_or_germ_from_a_replacement_lot(batch_and_lot):
    invoice = _pdf(_FIRST_PAGE.replace(" NOT SIZED", ""), _SECOND_PAGE)
    letter = _pdf(f"Test Date Confirmation\nONION\nSAMPLE\n{batch_and_lot}\n96%\n2/2026")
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

    issues = []
    duplicate_results = nunhems.extract_nunhems_data_from_bytes(
        [("invoice.pdf", first), ("copy.pdf", first), ("other.pdf", _pdf(*other_pages))], [], issues=issues,
    )
    assert list(duplicate_results) == ["other.pdf"]
    assert any("Invoice 7212345678 appears in more than one PDF" in issue for issue in issues)


def test_nunhems_recovers_an_unreadable_invoice_number_in_a_mixed_pdf(monkeypatch):
    ocr_calls = []
    second_invoice = [
        page.replace("7212345678", "7212345679").replace("4011234", "4011235")
        for page in (_FIRST_PAGE, _SECOND_PAGE)
    ]

    def ocr(data):
        ocr_calls.append(data)
        return [
            page.splitlines()
            for page in (_FIRST_PAGE, _SECOND_PAGE.replace("4011234", "4999999"), *second_invoice)
        ]

    monkeypatch.setattr(nunhems, "_extract_text_with_azure_ocr", ocr)
    masked_pages = [page.replace("7212345679", "721234????") for page in second_invoice]
    bundle = _pdf(_FIRST_PAGE, _SECOND_PAGE, *masked_pages)
    issues = []

    results = nunhems.extract_nunhems_data_from_bytes([("invoice.pdf", bundle)], [], issues=issues)

    assert len(ocr_calls) == 1
    assert not issues
    assert {row["VendorInvoiceNo"]: row["VendorLotNo"] for rows in results.values() for row in rows} == {
        "7212345678": "4011234",
        "7212345679": "4011235",
    }


def test_nunhems_reviews_readable_rows_without_guessing_missing_invoice_number(monkeypatch):
    monkeypatch.setattr(nunhems, "_extract_text_with_azure_ocr", _ocr_echo_native_text)
    first = _FIRST_PAGE.replace("7212345678", "721234????")
    second = (_SECOND_PAGE.replace("7212345678", "721234????")
              .replace("Total Excl. Tax\n2,076.85 USD", f"{_CARROT_ROW}Total Excl. Tax\n3,326.85 USD"))
    issues = []
    results = nunhems.extract_nunhems_data_from_bytes([("invoice.pdf", _pdf(first, second))], [], issues=issues)
    incomplete, = results["invoice.pdf (page 1)"]
    carrot, = results["invoice.pdf (page 2)"]

    assert not incomplete["VendorInvoiceNo"]
    assert not carrot["VendorInvoiceNo"]
    assert incomplete["PurchaseOrder"] == "PO-91409"
    assert not incomplete["VendorLotNo"]
    assert not incomplete["VendorBatchNo"]
    assert (carrot["VendorLotNo"], carrot["VendorBatchNo"]) == ("4011235", "0000004321")
    assert sum("Could not read the Nunhems invoice number" in issue for issue in issues) == 2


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
    germ = _pdf("Test Date Confirmation\n0000001234 / 12345678901\n95%\n11/2026")
    results = nunhems.extract_nunhems_data_from_bytes([
        ("legacy-invoice.pdf", invoice), ("customs.pdf", customs), ("cert.pdf", certificate), ("packing.pdf", packing),
        ("germ.pdf", germ),
    ], [])

    item, = results["customs.pdf"]
    assert (item["VendorInvoiceNo"], item["PurchaseOrder"], item["VendorLotNo"]) == (
        "916123456", "PO-91409", "12345678901",
    )
    assert (item["GrowerGerm"], item["Purity"], item["Inert"]) == (95, 99.99, 0.01)
    assert (item["Germ"], item["GermDate"]) == (95, "11/01/2026")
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
    first_with_terms = (_FIRST_PAGE.replace("10\n4023456789", f"{_IMMEDIATE_TERMS}\n10\n4023456789")
                        .replace("500.000 THS", "500.000\nTHS").replace("USD / 1 THS", "USD / 1\nTHS"))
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

    monkeypatch.setattr(nunhems, "_extract_text_with_azure_ocr", _ocr_echo_native_text)
    response = client.post("/", data={
        "vendor": "nunhems", "pdfs": (BytesIO(_pdf(_FIRST_PAGE)), "incomplete.pdf"),
    })
    assert response.status_code == 200
    html = response.get_data(as_text=True)
    assert 'id="create-lots-btn"' in html
    assert 'data-review-field=' not in html
    assert 'aria-invalid=' not in html
    for field in ("VendorLotNo", "VendorBatchNo"):
        assert re.search(rf'<div\b[^>]*data-field="{field}"[^>]*contenteditable="true"[^>]*>\s*</div>', html)

    unreadable_price = _FIRST_PAGE.replace("2,845.00\n", "")
    response = client.post("/", data={
        "vendor": "nunhems", "pdfs": (BytesIO(_pdf(unreadable_price, _SECOND_PAGE)), "unreadable-price.pdf"),
    })
    assert response.status_code == 200
    html = response.get_data(as_text=True)
    assert 'data-review-field=' not in html
    assert re.search(r'<div\b[^>]*data-field="TotalPrice"[^>]*contenteditable="true"[^>]*>\s*</div>', html)
    assert re.search(r'<div\b[^>]*data-field="TotalQuantity"[^>]*>\s*500(?:\.0)?\s*</div>', html)
    assert re.search(r'<div\b[^>]*data-field="VendorLotNo"[^>]*>\s*4011234\s*</div>', html)

    response = client.post("/", data={
        "vendor": "nunhems", "pdfs": (BytesIO(_pdf(_PICKING)), "picking.pdf"),
    })
    assert response.status_code == 422
    assert b"No Nunhems invoice lines were found" in response.data

    response = client.post("/", data={"vendor": "nunhems", "pdfs": [
        (BytesIO(_pdf(_FIRST_PAGE, _SECOND_PAGE)), "invoice.pdf"),
        (BytesIO(_pdf("")), "nals.pdf"),
    ]})
    assert response.status_code == 200
    assert b'id="create-lots-btn"' in response.data

<div align="center">

# DocFlow

### Human-in-the-loop invoice intelligence for Microsoft Dynamics 365 Business Central

DocFlow turns supplier PDF bundles into reviewed, traceable ERP transactions—combining fast local extraction, OCR fallback, vendor-aware reconciliation, and guarded Business Central writeback in one production workflow.

<p>
  <img alt="Python 3.10+" src="https://img.shields.io/badge/Python-3.10%2B-3776AB?style=for-the-badge&logo=python&logoColor=white">
  <img alt="Flask" src="https://img.shields.io/badge/Flask-Web%20Application-000000?style=for-the-badge&logo=flask&logoColor=white">
  <img alt="Azure AI Document Intelligence" src="https://img.shields.io/badge/Azure%20AI-Document%20Intelligence-0078D4?style=for-the-badge&logo=microsoftazure&logoColor=white">
  <img alt="Dynamics 365 Business Central" src="https://img.shields.io/badge/Dynamics%20365-Business%20Central-002050?style=for-the-badge&logo=microsoftdynamics365&logoColor=white">
  <img alt="PostgreSQL" src="https://img.shields.io/badge/PostgreSQL-Telemetry%20%26%20Token%20Cache-4169E1?style=for-the-badge&logo=postgresql&logoColor=white">
  <img alt="Debian" src="https://img.shields.io/badge/Debian-Production%20Deployment-A81D33?style=for-the-badge&logo=debian&logoColor=white">
</p>

[Overview](#overview) · [Product tour](#product-tour) · [Architecture](#architecture) · [Engineering](#engineering-highlights) · [Setup](#local-development)

</div>

> [!NOTE]
> Conceived, architected, shipped, and supported end-to-end by a sole developer—from problem discovery and vendor reverse-engineering to Business Central integration and Debian deployment. The production workflow reduced manual invoice-entry time by **at least 80%**.

## Overview

| Supplier coverage | Workflow coverage | Production impact | Automation model |
|:---:|:---:|:---:|:---:|
| **6 suppliers** | **8 document workflows** | **≥80% less manual entry** | **Human-in-the-loop** |

Invoice automation becomes difficult when every supplier expresses the same business facts differently. A purchase can arrive as a searchable invoice, a scanned packing list, a quality certificate, or a multi-file bundle—with inconsistent descriptions, duplicated lots, and purchase orders that may already be archived.

DocFlow handles that variability as an engineering problem rather than a single OCR call:

1. **Extract cheaply first.** PyMuPDF reads native PDF text whenever the document has a usable text layer.
2. **Escalate only when needed.** Low-text or scanned pages fall back to Azure AI Document Intelligence in supported workflows.
3. **Apply supplier context.** Dedicated adapters reconcile invoices, packing lists, analysis reports, and quality data.
4. **Match conservatively.** Normalized tokens, vendor-aware scoring, active and archived PO searches, and explicit tie rejection prevent silent guesses.
5. **Keep a person in control.** Users review and edit extracted fields before any ERP write.
6. **Write back safely.** Authenticated REST/OData calls create invoices and lots, attach source documents, and update supported operational fields.

## Product tour

### 1. Select a workflow and upload the document bundle

<p align="center">
  <img
    src="docs/screenshots/docflow-upload.png"
    alt="DocFlow upload screen with vendor selection and drag-and-drop PDF intake"
    width="920"
  >
</p>

### 2. Review, correct, and approve extracted ERP lines

<p align="center">
  <img
    src="docs/screenshots/docflow-review.png"
    alt="DocFlow human review screen showing editable invoice lines before Business Central creation"
    width="1100"
  >
</p>

The review surface deliberately exposes ERP item/resource mappings, quantities, costs, and calculated totals before submission. Low-confidence or tied matches remain unresolved for a user instead of being auto-posted.

For **Seminis, Syngenta, and Nunhems**, include shipment confirmations or packing lists with the usual invoice documents to suggest the **Inbound Tracking #** on matching lot rows. The suggested value remains editable. Tracking must be explicitly labeled and match a lot or batch, with any available PO/invoice references agreeing. Conflicting tracking numbers, unreadable shipment pages, and documents containing multiple orders or invoices stay manual. **Sakata tracking remains manual**, since it arrives by email.

## Architecture

```mermaid
flowchart LR
    A["Supplier PDF bundle"] --> B{"Usable text layer?"}
    B -->|Yes| C["PyMuPDF extraction"]
    B -->|Scanned / low text| D["Azure AI Document Intelligence"]
    C --> E["Vendor-specific adapter"]
    D --> E

    E --> F["Normalize fields & aggregate duplicate lots"]
    F --> G["Active + archived purchase-order lookup"]
    G --> H{"Unique ERP match?"}
    H -->|Yes| I["Prefill review UI"]
    H -->|Tie / low confidence| J["Flag for manual resolution"]
    J --> I

    I --> K["User verifies & submits"]
    K --> L["Microsoft Entra ID + MSAL"]
    L --> M["Dynamics 365 Business Central"]
    M --> N["Invoices · lines · lots · PDF attachments · date updates"]

    E -. "method, pages, timing" .-> O["PostgreSQL telemetry"]
    L -. "serialized token cache" .-> O
```

### Request path

```text
Browser / Jinja2 UI
        │
        ▼
Flask orchestration layer
        │
        ├── PyMuPDF-first extraction
        ├── Azure AI OCR fallback
        ├── Vendor-specific parsers
        ├── Reconciliation and exception rules
        ├── PostgreSQL logging + MSAL cache
        └── Business Central REST/OData writeback
```

## Engineering highlights

| Layer | What was engineered |
|---|---|
| **Document intelligence** | A PyMuPDF-first pipeline with selective Azure AI Document Intelligence fallback for scanned and low-text PDFs. |
| **Supplier adapters** | Dedicated parsing and reconciliation logic for six suppliers across eight workflows, including multi-document invoice, packing, analysis, quality, and shipping scenarios. |
| **ERP reconciliation** | Normalized token comparison, vendor-aware fuzzy scoring, duplicate-lot aggregation, active/archived PO lookups, configurable thresholds, and explicit tie rejection. |
| **Human review** | Editable Jinja2/Bootstrap review screens that surface uncertain mappings and require confirmation before Business Central writes. |
| **ERP integration** | Business Central REST/OData integrations for purchase invoice headers and lines, lot creation, source-PDF attachment, and supported shipping-date updates. |
| **Identity** | Microsoft Entra ID authorization-code flow through MSAL, eight-hour Flask sessions, silent refresh, and PostgreSQL-backed serialized token caching. |
| **Reliability** | OData-safe input quoting, payload normalization, Business Central error propagation, ETag-based conflict handling with one refetch/retry, best-effort temporary-file cleanup, and timing telemetry. |
| **Operations** | PostgreSQL processing logs capture vendor, document, extraction method, page counts, and lifetime OCR/text usage statistics for troubleshooting. |

## Supplier and workflow coverage

| Supplier | Workflow |
|---|---|
| **Sakata** | Invoice and lot/quality reconciliation |
| **HM Clause** | Invoice and supporting-document reconciliation |
| **Seminis** | Invoice, packing, and analysis-document reconciliation |
| **Nunhems** | Multi-document invoice, packing, germination, and quality reconciliation |
| **Syngenta** | Invoice extraction with page-level OCR support and ERP matching |
| **Kamterter** | Canada invoice creation and source-PDF attachment |
| **Kamterter** | Allowlisted US invoice workflow |
| **Kamterter** | Shipping-report workflow with ETag-aware estimated-date updates |

## Guardrails for ERP automation

- **No automatic guess on ties:** equal top scores return no match and stay in the review workflow.
- **Human approval before writeback:** extracted and reconciled values remain editable until submission.
- **Allowlisted destinations:** Canada and US Business Central targets are resolved from server-side configuration rather than browser-supplied URLs.
- **Optimistic-concurrency handling:** stale ETags trigger one controlled refetch and retry instead of overwriting newer data.
- **Actionable failures:** downstream Business Central messages and HTTP status codes are propagated to the UI/logs.
- **Cost-aware extraction:** native PDF text is preferred; OCR is used only when a supported workflow needs it.
- **Operational visibility:** extraction method, pages processed, timing, and recent activity are retained for diagnosis.

## Technology stack

| Area | Technologies |
|---|---|
| **Backend** | Python, Flask, Werkzeug |
| **Document processing** | PyMuPDF, Azure AI Document Intelligence |
| **ERP and identity** | Dynamics 365 Business Central, REST, OData V4, Microsoft Entra ID, MSAL/OAuth 2.0 |
| **Data** | PostgreSQL, psycopg2, pandas, openpyxl |
| **Frontend** | Jinja2, JavaScript, Bootstrap, HTML/CSS |
| **Platform** | Debian/Linux |

## Repository structure

```text
invoice-ocr/
├── app.py                    # Flask routes, auth, reconciliation, and BC orchestration
├── db_logger.py              # Processing telemetry and lifetime statistics
├── vendor_extractors/        # Supplier-specific parsers and document pipelines
│   ├── hm_clause.py
│   ├── kamterter.py
│   ├── kamterter_shipping.py
│   ├── kamterter_us.py
│   ├── nunhems.py
│   ├── sakata.py
│   ├── seminis.py
│   └── syngenta.py
├── templates/                # Upload, review, logs, and authentication views
├── static/                   # Application branding and browser assets
├── test_bc_post.py           # Manual Business Central integration smoke test
└── requirements.txt
```

## Local development

> [!IMPORTANT]
> This is an organization-specific integration, not a standalone OCR demo. Running it requires an Entra tenant, Azure AI Document Intelligence, PostgreSQL, a Business Central environment, and the custom AL API/OData objects expected by the application.

### Prerequisites

- Python **3.10+**
- PostgreSQL
- An Azure AI Document Intelligence resource
- A Microsoft Entra app registration with an authorized local redirect URI
- A Dynamics 365 Business Central environment with the required custom API pages and OData web services

### 1. Clone and install

```bash
git clone https://github.com/privo211/invoice-ocr.git
cd invoice-ocr

python3 -m venv venv
source venv/bin/activate
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
```

### 2. Configure the application

Create a local `.env` file. Never commit live credentials.

```dotenv
SECRET_KEY=<long-random-value>

AZURE_TENANT_ID=<entra-tenant-id>
AZURE_CLIENT_ID=<entra-application-id>
AZURE_CLIENT_SECRET=<entra-client-secret>

# Keep the trailing slash.
AZURE_ENDPOINT=https://<document-intelligence-resource>.cognitiveservices.azure.com/
AZURE_KEY=<document-intelligence-key>

BC_COMPANY=<url-encoded-company-name>
BC_ENV=<business-central-environment>

# Optional US Kamterter sandbox target.
BC_US_ENV=<us-sandbox-environment>
BC_US_COMPANY=<us-company-name>
```

For **Kamterter (US SANDBOX)**, upload the invoice PDFs. The portal looks up each
TR in open and posted assemblies in **Production-Holland**, company **Stokes
Seeds US**, and uses the Resource code and unit from a unique match. Treatment
quantities come from the PDF's shipped weights. `M` on the PDF matches `MS` in
Business Central. Missing or invalid weights and unit mismatches need review
before creation. A TR present in both sets needs review for partial posting.
Creating the invoice sends it and the PDF to the configured US Sandbox. Review
and reconcile the invoice in Business Central before posting.

In Production-Holland, install [query 50142](business_central/50142KamterterPostedAssemblies.Query.al)
and publish it as `KamterterPostedAssemblies` in **Web Services**. The open lookup
uses page 900 published as `Assembly_Order_Excel` and its Lines subpage in the
same company. The portal user needs read access to the assembly data and
permission to execute the query. The US Sandbox needs the purchase invoice
extension and permissions to create invoices and attachments.

Register this development redirect URI in Microsoft Entra ID:

```text
http://localhost:5001/auth/callback
```

Configure PostgreSQL for the application and ensure the runtime identity can create/use the processing tables. Production credentials should be supplied through environment variables or a secret manager—not source control.

The application manages its processing-log and lifetime-statistics tables. Its MSAL cache additionally expects a table compatible with:

```sql
CREATE TABLE IF NOT EXISTS msal_token_cache (
    user_name TEXT PRIMARY KEY,
    token_cache_data TEXT NOT NULL,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);
```

### 3. Start the development server

Using the Flask CLI ensures `.env` is loaded before the application is imported:

```bash
flask --app app run --host 0.0.0.0 --port 5001
```

Open [http://localhost:5001](http://localhost:5001).

### Citron Hygiene sandbox pilot

The pilot uses the existing `BC_ENV` and `BC_COMPANY` settings. The vendor
appears in the Invoice Processor when the company is set and the environment
name begins with `Sandbox`. The Canadian vendor `12444` and G/L account `608300`
are set in `vendor_extractors/citron.py`. The signed-in user needs permission to
read and create purchase invoices and document attachments in that sandbox.
Check the vendor and G/L defaults for dimensions and HST during the first run.

Select **Citron Hygiene (SANDBOX)** and upload one or more invoice PDFs, up to
25 MB total. Review the dates and totals on each card, then select **Create
Purchase Invoice** on the card you want to submit. The pre-tax amount goes on one G/L
line for the service period with location `THOROLD`, tax group `SUPPLIES`,
Department `ADM-GEN`, and Vendor Code `SUPPLIES`. If Business Central inserts
the known unpriced `608300` template line, DocFlow fills that line in place.
When one service line reconciles to the subtotal, the pilot preserves the PDF
quantity and unit price. The attachment keeps the uploaded filename. The result shows the BC
invoice number. DocFlow logs discrepancies in totals or dates. Review, post, and pay
through the usual BC flow.

Keep the `uploads/citron` directory private and shared by the app's workers on
the same host. A review expires after eight hours. New Citron uploads clean up
expired PDFs. If invoice creation timed out and BC has no matching invoice,
reconcile the original request before clearing the matching
`<scope>-<invoice-number>.state` file whose contents are `pending`. This lets the
user retry without risking a second invoice while the first request is still
processing.

On retry, Citron checks a matching unposted invoice against the `PurchaseHeaders`
API also used by Kamterter. If a recorded invoice was deleted and BC confirms no
matching invoice remains, the next submission can create a replacement. A posted
match still blocks a duplicate.

Run the offline pilot checks with `python3 -m pytest -q test_citron_workflow.py`.

### Preview the UI with sample data

The Blue Canvas interface uses Georgia page titles, a static texture, shared light
and dark themes, and short entrance and hover transitions that respect reduced
motion. Short hints appear on hover or keyboard focus for upload controls, lookups,
and lot setup fields; Escape dismisses them. The header and workspaces adapt to
desktop monitors, with a wider upload form and a two-column results grid. A single
lot stays in the left column; tablet and phone layouts stack the cards while
retaining the same controls and flow.
To review all pages without production
credentials or integrations:

```bash
python3 scripts/preview_ui.py
```

Open [the home page](http://127.0.0.1:8766/) or
[the vendor preview directory](http://127.0.0.1:8766/_preview).
This local server renders the actual application templates with synthetic data;
it does not run extraction, authentication, database access, or Business Central
writes. The production application still runs through `app.py`.
The preview directory also links simulated lot-creation outcomes. The existing
success, error, and summary messages share the refined lot-selection dialog style,
with green or red header gradients and an OK button, preserving their wording and
acknowledgement flow. The create-lots action retains its green color, with the same
gradient treatment and hover motion as the upload page's Extract Data button.

Run the offline UI and workflow checks with:

```bash
python3 -m pytest -q test_lot_creation_fields.py test_seminis_lot_parsing.py test_seminis_analysis.py test_tracking_extraction.py test_tracking_workflow.py test_ui_messages.py
```

The Blue Canvas release is a single UI commit on top of the production baseline
tagged `ui-before-blue-canvas-2026-10-03`. To roll back, revert that UI commit and
push the revert, then pull and restart the service using the existing deployment
process. No dependency or database migration is required. The refreshed theme
stores its preference separately, preserving the previous UI's saved preference.

<details>
<summary><strong>Required Business Central surfaces</strong></summary>

The application expects organization-specific API pages, queries, or published OData web services including:

- `PVORA/VendorInvoiceAutomation/v2.0/PurchaseHeaders`
- `PVORA/VendorInvoiceAutomation/v2.0/PurchaseLines`
- `PurchaseOrderQuery`
- `ArchivePurchaseOrderQuery`
- `Items` and `FilteredItems`
- `Package_Descriptions_List_Excel`
- `Lot_Treatments_Card_Excel`
- `Lot_Treatments_Card_2_Excel`
- `Lot_Info_Card`
- `Assembly_Order_Excel`

Their schemas and permissions must match the fields used by the Flask integration.

</details>

### Integration-test warning

> [!CAUTION]
> `test_bc_post.py` is a **live integration smoke test**, not an isolated unit test. It sends a write request to the configured Business Central sandbox. Review its environment and payload before running it, and never point it at production.

## Production deployment

The application was deployed and supported on Debian. For a new production deployment:

- run Flask behind a production WSGI server and TLS-terminating reverse proxy;
- keep Entra, Azure AI, PostgreSQL, and Flask secrets outside the repository;
- grant the Entra identity only the Business Central permissions it requires;
- use separate, explicit environment/company configuration for Canada and US targets;
- back up PostgreSQL token and telemetry data according to organizational policy;
- monitor application timing logs, OCR usage, API failures, and ETag conflicts.

## Design principles

1. **Prefer deterministic extraction over unnecessary OCR.** It is faster, cheaper, and easier to debug.
2. **Model supplier differences explicitly.** Vendor adapters keep special cases isolated and testable.
3. **Treat ambiguity as a workflow state.** A missing suggestion is safer than a confident-looking wrong one.
4. **Keep people at the approval boundary.** Automation prepares ERP work; a user authorizes it.
5. **Propagate operational context.** Errors, methods, timing, and page counts should be visible enough to support production.

## Project ownership

DocFlow was conceived, architected, implemented, deployed, and supported by **[Priyanshu Vora](https://github.com/privo211)** as the sole developer. The work covered problem discovery, document reverse-engineering, OCR strategy, reconciliation algorithms, identity, custom Business Central integrations, user experience, data persistence, deployment, and ongoing support.

<div align="center">

### Explore more

[Portfolio](https://priyanshuvora.com) · [Source code](https://github.com/privo211/invoice-ocr) · [GitHub profile](https://github.com/privo211)

<sub>Built to turn messy supplier documents into controlled, reviewable ERP actions.</sub>

</div>

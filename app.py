#app.py

from flask import Flask, render_template, request, jsonify, session, redirect, url_for
from itsdangerous import BadSignature, URLSafeSerializer, URLSafeTimedSerializer
from werkzeug.utils import secure_filename
from werkzeug.middleware.proxy_fix import ProxyFix
import os
import json
import re
from math import isfinite
import fitz
import requests
from datetime import date, datetime, timedelta
from decimal import Decimal, InvalidOperation
import difflib
from difflib import get_close_matches
import msal
from dotenv import load_dotenv
from functools import cache, wraps
from multiprocessing import Pool, cpu_count
from pathlib import Path
from tempfile import NamedTemporaryFile
from uuid import uuid4
from citron_purchasing import CitronDraftError, create_citron_draft
from vendor_extractors.citron import CITRON_GL_ACCOUNT_NO, CITRON_VENDOR_NO, citron_service_description, extract_citron_invoice
from vendor_extractors.sakata import load_package_descriptions, get_po_items
from vendor_extractors.hm_clause import extract_hm_clause_data_from_bytes, find_best_hm_clause_package_description
from vendor_extractors.kamterter import extract_kamterter_data_from_bytes
from vendor_extractors.kamterter_us import (
    UNIT_COST_PRECISION, US_KAMTERTER_VENDOR,
    extract_kamterter_us_data_from_bytes,
)
from vendor_extractors.kamterter_shipping import extract_kamterter_shipping_data_from_bytes
from vendor_extractors.seminis import extract_seminis_data_from_bytes, find_best_seminis_package_description
from vendor_extractors.syngenta import extract_syngenta_data_from_bytes
from vendor_extractors.nunhems import NunhemsInvoiceError, extract_nunhems_data_from_bytes
from vendor_extractors.tracking import prefill_tracking_numbers, merge_tracking_metadata
import time
import logging
import psycopg2
import db_logger
import urllib.parse

app = Flask(__name__)
# Application setup
app.wsgi_app = ProxyFix(app.wsgi_app, x_proto=1, x_host=1)
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
UPLOAD_FOLDER = os.path.join(BASE_DIR, "uploads")
app.config["UPLOAD_FOLDER"] = UPLOAD_FOLDER
app.secret_key = os.environ["SECRET_KEY"]
kamterter_review = URLSafeSerializer(app.secret_key, salt="kamterter-us-review")
citron_review = URLSafeTimedSerializer(app.secret_key, salt="citron-review")
CITRON_REVIEW_SECONDS = 8 * 60 * 60
CITRON_MAX_UPLOAD_BYTES = 25 * 1024 * 1024
app.permanent_session_lifetime = timedelta(hours=8)
os.makedirs(UPLOAD_FOLDER, exist_ok=True)

# Configure logging
logging.basicConfig(level=logging.INFO)
app.logger.setLevel(logging.INFO)
db_logger.init_app(app)
# ---- POSTGRES MSAL CACHE CONFIG ----
DB_CONFIG = {
    'host': 'localhost',
    'database': 'invoice_ocr',
    'user': 'priyanshu',
    'password': 'reorg0211',
}

# Load environment variables
load_dotenv()
BC_TENANT = os.environ["AZURE_TENANT_ID"]
BC_COMPANY = os.environ["BC_COMPANY"]
BC_ENV_DEFAULT = os.environ.get("BC_ENV", "SANDBOX-25C")
BC_US_ENV = os.environ.get("BC_US_ENV", "Sandbox-Holland-260216")
BC_US_COMPANY = os.environ.get("BC_US_COMPANY", "Stokes Seeds US")
CLIENT_ID = os.environ["AZURE_CLIENT_ID"]
CLIENT_SECRET = os.environ["AZURE_CLIENT_SECRET"]
AUTHORITY = f"https://login.microsoftonline.com/{BC_TENANT}"
REDIRECT_PATH = "/auth/callback"
SCOPE_BC = ["https://api.businesscentral.dynamics.com/.default"]

KAMTERTER_BC_TARGETS = {
    "kamterter": {
        "environment": "Production",
        "company": urllib.parse.unquote(BC_COMPANY),
        "label": "Canada LIVE",
    },
    "kamterter_us": {
        "environment": BC_US_ENV,
        "company": urllib.parse.unquote(BC_US_COMPANY),
        "label": "US SANDBOX",
    },
}
KAMTERTER_EXTRACTORS = {
    "kamterter": extract_kamterter_data_from_bytes,
    "kamterter_us": extract_kamterter_us_data_from_bytes,
}


def get_kamterter_bc_target(target_key: str | None) -> dict[str, str] | None:
    """Resolve an allowlisted Kamterter destination without trusting browser-supplied URLs."""
    if not target_key:
        return None
    target_key = target_key.strip().lower()
    target = KAMTERTER_BC_TARGETS.get(target_key)
    if target_key == "kamterter_us" and not target["environment"].casefold().startswith("sandbox"):
        return None
    return target

def get_bc_env(vendor: str | None = None) -> str:
    """Use Production for live vendors and the configured default for other workflows."""
    if vendor and vendor.strip().lower() in {"seminis", "hm_clause", "sakata", "syngenta", "kamterter", "nunhems"}:
        return "Production"
    return BC_ENV_DEFAULT

def normalize_customer_po(value) -> str:
    """Return the one five-digit PO number in value, without a PO prefix."""
    text = str(value or "").strip()
    matches = re.findall(r"(?<!\d)(\d{5})(?!\d)", text)
    return matches[0] if len(matches) == 1 else ""

def normalize_lot_date(value) -> str | None:
    """Normalize supported invoice/UI date formats for Business Central."""
    text = str(value or "").strip()
    if not text or text.lower() == "none":
        return None

    for date_format in ("%m/%d/%Y", "%m/%d/%y", "%Y-%m-%d"):
        try:
            return datetime.strptime(text, date_format).date().isoformat()
        except ValueError:
            continue
    return None

def parse_optional_boolean(value) -> bool | None:
    """Parse a browser boolean while preserving an omitted field as None."""
    if value is None:
        return None
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)) and value in (0, 1):
        return bool(value)

    text = str(value).strip().lower()
    if text in {"true", "1", "yes", "on"}:
        return True
    if text in {"false", "0", "no", "off", ""}:
        return False
    raise ValueError(f"Invalid boolean value: {value}")

app.jinja_env.filters["customer_po"] = normalize_customer_po

# --- Minimal helpers for OData/BC error handling ---
def _odata_quote(value: str) -> str:
    """Escape single quotes for OData string literals by doubling them."""
    # ponytail: minimal escaping sufficient for OData string literal context
    return str(value).replace("'", "''")

def _kamterter_assembly_lookup(token):
    odata_base = (
        f"https://api.businesscentral.dynamics.com/v2.0/{BC_TENANT}/Production-Holland/"
        "ODataV4/Company('Stokes%20Seeds%20US')"
    )

    def get_rows(service, params):
        response = timed_get(
            f"{odata_base}/{service}",
            headers={"Authorization": f"Bearer {token}", "Accept": "application/json"},
            params=params,
            timeout=20, allow_redirects=False,
        )
        if response.status_code != 200:
            raise requests.HTTPError(response=response)
        try:
            data = response.json()
        except ValueError as exc:
            raise requests.RequestException(f"Invalid response from {service}") from exc
        rows = data.get("value") if isinstance(data, dict) else None
        if (not isinstance(rows, list) or data.get("@odata.nextLink")
                or any(not isinstance(row, dict) for row in rows)):
            raise requests.RequestException(f"Invalid or incomplete response from {service}")
        return rows

    @cache
    def lookup(order_no):
        order_filter = _odata_quote(order_no)
        posted = get_rows("KamterterPostedAssemblies", {"$filter": f"OrderNo eq '{order_filter}'"})
        if any(row.get("OrderNo") != order_no for row in posted):
            raise requests.RequestException("Posted assembly response does not match the TR")
        rows = [{**row, "AssemblyStatus": "Posted"} for row in posted]

        lines_field = "Assembly_Order_ExcelLines"
        open_orders = get_rows("Assembly_Order_Excel", {
            "$filter": f"No eq '{order_filter}'",
            "$select": "No",
            "$expand": f"{lines_field}($select=Type,No,Unit_of_Measure_Code)",
        })
        for order in open_orders:
            lines = order.get(lines_field)
            if (order.get("No") != order_no or not isinstance(lines, list)
                    or order.get(f"{lines_field}@odata.nextLink")
                    or any(not isinstance(line, dict) for line in lines)):
                raise requests.RequestException("Invalid or incomplete open assembly lines")
            for line in lines or [{}]:
                rows.append({
                    "AssemblyNo": order_no, "AssemblyStatus": "Open", "LineType": line.get("Type"),
                    "ResourceNo": line.get("No"),
                    "UnitOfMeasure": line.get("Unit_of_Measure_Code"),
                })
        return rows

    return lookup

def _bc_error_message(resp: requests.Response) -> str:
    """Extract Business Central error message if present; fallback to text."""
    try:
        data = resp.json()
        err = data.get("error") or {}
        msg = err.get("message")
        if isinstance(msg, str) and msg.strip():
            return msg
    except Exception:
        pass
    return resp.text

def load_cache():
    """Load MSAL cache for this user from PostgreSQL."""
    cache = msal.SerializableTokenCache()
    user_name = session.get("user_name")
    if user_name:
        conn = psycopg2.connect(**DB_CONFIG)
        cur = conn.cursor()
        cur.execute("""
            SELECT token_cache_data 
            FROM msal_token_cache 
            WHERE user_name = %s
        """, (user_name,))
        row = cur.fetchone()
        if row:
            cache.deserialize(row[0])
        cur.close()
        conn.close()
    return cache

def save_cache(cache):
    """Save MSAL cache for this user to PostgreSQL."""
    if cache.has_state_changed:
        user_name = session.get("user_name")
        if user_name:
            conn = psycopg2.connect(**DB_CONFIG)
            cur = conn.cursor()
            cur.execute("""
                INSERT INTO msal_token_cache (user_name, token_cache_data, updated_at) 
                VALUES (%s, %s, %s) 
                ON CONFLICT (user_name) 
                DO UPDATE SET token_cache_data = EXCLUDED.token_cache_data,
                              updated_at = EXCLUDED.updated_at
            """, (user_name, cache.serialize(), datetime.now()))
            conn.commit()
            cur.close()
            conn.close()

def clear_cache():
    """Clear MSAL Token Cache for this user."""
    user_name = session.get("user_name")
    if user_name:
        conn = psycopg2.connect(**DB_CONFIG)
        cur = conn.cursor()
        cur.execute("DELETE FROM msal_token_cache WHERE user_name = %s", (user_name,))
        conn.commit()
        cur.close()
        conn.close()

def build_msal_app(cache=None) -> msal.ConfidentialClientApplication:
    return msal.ConfidentialClientApplication(
        client_id=CLIENT_ID,
        client_credential=CLIENT_SECRET,
        authority=AUTHORITY,
        token_cache=cache,
    )


def refresh_bc_user_token():
    cache = load_cache()
    msal_app = build_msal_app(cache)
    accounts = msal_app.get_accounts()
    if accounts:
        result = msal_app.acquire_token_silent(scopes=SCOPE_BC, account=accounts[0])
        if result and "access_token" in result:
            session["user_token"] = result["access_token"]
            save_cache(cache)
    return session.get("user_token")

# Timing decorators
def timed_func(label: str):
    def decorator(fn):
        @wraps(fn)
        def wrapper(*args, **kwargs):
            start = time.perf_counter()
            result = fn(*args, **kwargs)
            elapsed = time.perf_counter() - start
            app.logger.info(f"[TIMING] {label} took {elapsed:.2f}s")
            return result
        return wrapper
    return decorator

def timed_get(url, **kwargs):
    start = time.perf_counter()
    resp = requests.get(url, **kwargs)
    elapsed = time.perf_counter() - start
    app.logger.info(f"[TIMING] GET {url} took {elapsed:.2f}s")
    resp.raise_for_status()
    return resp

def timed_post(url, **kwargs):
    start = time.perf_counter()
    resp = requests.post(url, **kwargs)
    elapsed = time.perf_counter() - start
    app.logger.info(f"[TIMING] POST {url} took {elapsed:.2f}s")
    resp.raise_for_status()
    return resp

def timed_patch(url, **kwargs):
    start = time.perf_counter()
    resp = requests.patch(url, **kwargs)
    elapsed = time.perf_counter() - start
    app.logger.info(f"[TIMING] PATCH {url} took {elapsed:.2f}s")
    return resp

# Token validation
@timed_func("token_is_valid")
def token_is_valid(access_token: str, *, environment="Production") -> bool:
    if not access_token:
        return False
    test_url = (
        f"https://api.businesscentral.dynamics.com/v2.0/"
        f"{BC_TENANT}/{environment}/ODataV4/"
        f"Company('{BC_COMPANY}')/Items?$top=1"
    )
    try:
        resp = timed_get(
            test_url,
            headers={"Authorization": f"Bearer {access_token}"}, timeout=15,
        )
        return resp.status_code == 200
    except requests.exceptions.RequestException:
        return False

def find_best_bc_item_match(
    vendor_desc: str, bc_options: list[dict], vendor: str = None, *,
    variety: str | None = None, vendor_treatment: str = "",
) -> str | None:
    """
    Finds the best BC Item Number using a hybrid approach with strict validation:
    1. Fuzzy String Similarity (Base Score 0-100)
    2. ID Substring Matching (Bonus +61) -> STRICTLY for Numeric/Alphanumeric codes
    3. Seminis Core Name Bonus (+100 per word) -> Emphasizes variety name over generic terms
    4. Syngenta Capitalization Bonus (+20 per word) -> Weights uppercase vendor words higher
    5. Tie-Breaking: If multiple items have the same top score, return None (Manual).
    """
    if not vendor_desc or not bc_options:
        return None

    # Normalization helper: Lowercase and space-separated punctuation
    def normalize(text):
        return re.sub(r'[^\w\s]', ' ', text.lower())

    if vendor == "nunhems" and variety:
        variety_words = " ".join(normalize(variety).split())
        treatment = vendor_treatment.lower()
        choices = set()
        for option in bc_options:
            description = " ".join(normalize(option.get("Description") or "").split())
            if not option.get("No") or f" {variety_words} " not in f" {description} ":
                continue
            words = set(re.sub(r"\bnot treated\b", "untreated", description).split())
            conflicts = (
                treatment == "treated" and "untreated" in words
                or treatment == "untreated" and "treated" in words
            )
            if conflicts:
                continue
            choices.add(option["No"])
        return next(iter(choices)) if len(choices) == 1 else None

    # Helper: Normalize to set of tokens
    def get_tokens(text):
        if not text: return set()
        clean = normalize(text)
        return set(clean.split())

    norm_vendor = normalize(vendor_desc)
    vendor_tokens = set(norm_vendor.split())
    
    # --- 0a. Core Name Extraction (SEMINIS ONLY) ---
    core_tokens = set()
    if vendor == "seminis":
        # Capture text between dash and the first digit of package size
        match_core = re.search(r"-\s*(.+?)(?=\s+\d+)", vendor_desc.lower())
        if match_core:
            core_text = match_core.group(1)
            core_tokens = get_tokens(core_text)

    # --- 0b. Capitalized Word Extraction (SYNGENTA ONLY) ---
    # Extract words that are fully uppercase and length > 2 (avoids 'KS', 'LB', 'EA')
    capitalized_tokens = set()
    if vendor == "syngenta":
        # Split by non-word chars to handle punctuation attached to words
        # Only keep words that are ALL CAPS and longer than 2 chars (e.g. FLAME, PAYLOAD)
        raw_words = re.findall(r'\b[A-Z]{3,}\b', vendor_desc)
        capitalized_tokens = set(raw_words)

    best_match_no = None
    best_score = 0
    is_tie = False

    for option in bc_options:
        bc_desc = option.get("Description", "")
        if not bc_desc:
            continue
        
        bc_no = option.get("No", "")
        norm_bc = normalize(bc_desc)
        bc_tokens = set(norm_bc.split())

        # --- Scoring Logic ---
        score = 0

        # 1. Fuzzy Similarity (Base Score 0-100)
        sorted_vendor = " ".join(sorted(vendor_tokens))
        sorted_bc = " ".join(sorted(bc_tokens))
        
        fuzzy_ratio = difflib.SequenceMatcher(None, sorted_vendor, sorted_bc).ratio()
        score += fuzzy_ratio * 100 

        # 2. Critical ID Match (Bonus +61)
        id_match_found = False
        for v_tok in vendor_tokens:
            if len(v_tok) < 4 or v_tok.isalpha(): 
                continue 
            
            for b_tok in bc_tokens:
                if len(b_tok) < 4 or b_tok.isalpha(): 
                    continue
                
                if v_tok == b_tok or v_tok in b_tok or b_tok in v_tok:
                    score += 61 
                    id_match_found = True
                    break
            if id_match_found: break

        # 3. Core Name Bonus (Seminis Emphasis)
        if core_tokens:
            common_core = core_tokens.intersection(bc_tokens)
            if common_core:
                score += (len(common_core) * 100)

        # 4. Capitalization Bonus (Syngenta)
        # Boost score if a CAPITALIZED vendor word appears in the BC description
        if capitalized_tokens:
            for cap_word in capitalized_tokens:
                # Check normalized BC tokens for the presence of this word
                if cap_word.lower() in bc_tokens:
                    # e.g. Vendor "PAYLOAD" (caps) matches BC "payload" (norm)
                    score += 20 

        # 5. Selection & Tie Detection
        if score > best_score:
            best_score = score
            best_match_no = bc_no
            is_tie = False
        elif score == best_score and score > 0:
            is_tie = True

    # --- Strict Acceptance Criteria ---
    if is_tie:
        return None

    # Threshold check
    threshold = 60
    if vendor == "hm_clause":
        threshold = 30
    if vendor == "syngenta":
        threshold = 40  # Lowered threshold to work with Cap Bonus
    if vendor == "seminis":
        threshold = 50
    if vendor == "nunhems":
        threshold = 50
    
    if best_score >= threshold:
        return best_match_no
    
    return None

def aggregate_duplicate_lots(grouped_results: dict, vendor: str) -> dict:
    """
    Aggregates quantities and prices for duplicate lots based on the vendor.
    """
    if vendor == "sakata":
        flattened_results = {}
        for filename, items_list in grouped_results.items():
            flat_lots_list = []
            for item in items_list:
                for lot in item.get("Lots", []):
                    combined_lot = {k: v for k, v in item.items() if k != "Lots"}
                    combined_lot.update(lot)
                    if 'TotalQuantity' not in combined_lot:
                         combined_lot['TotalQuantity'] = item.get('QtyShipped')
                    flat_lots_list.append(combined_lot)
            
            if flat_lots_list:
                flattened_results[filename] = flat_lots_list
        grouped_results = flattened_results
        
    unique_items_map = {}
    processed_grouped_results = {}

    lot_keys = ["VendorLot", "VendorLotNo", "VendorProductLot"]
    batch_keys = ["VendorBatchLot", "VendorBatchNo"]
    desc_keys = ["VendorItemDescription", "VendorDescription"]

    for filename, items_list in grouped_results.items():
        processed_items_for_file = []
        for item in items_list:
            agg_key = None
            
            lot_no_raw = next((item.get(key) for key in lot_keys if item.get(key)), None)
            lot_no = lot_no_raw.strip() if lot_no_raw else None

            if vendor in ["hm_clause", "seminis"]:
                batch_no_raw = next((item.get(key) for key in batch_keys if item.get(key)), None)
                batch_no = batch_no_raw.strip() if batch_no_raw else None
                if lot_no and batch_no:
                    agg_key = (lot_no, batch_no)
            
            elif vendor == "syngenta":
                batch_no = (item.get("VendorBatchNo") or "").strip()
                item_no = item.get("VendorItemNumber")
                if lot_no and batch_no and item_no:
                    agg_key = (item.get("VendorInvoiceNo"), item.get("PurchaseOrder"), item_no,
                               lot_no, batch_no, item.get("PackageDescription"))

            elif vendor == "sakata":
                item_no = item.get("VendorItemNumber")
                if lot_no and item_no:
                    agg_key = (lot_no, item_no)
                elif lot_no:
                    agg_key = (lot_no,)

            if not agg_key:
                processed_items_for_file.append(item)
                continue

            try:
                current_qty = float(item.get("TotalQuantity", 0) or 0)
                current_price = float(item.get("TotalPrice", 0) or 0)
                current_upcharge = float(item.get("TotalUpcharge", 0) or 0)
                current_discount = float(item.get("TotalDiscount", 0) or 0)
            except (ValueError, TypeError):
                processed_items_for_file.append(item)
                continue

            if agg_key in unique_items_map:
                existing_item = unique_items_map[agg_key]
                if vendor in {"seminis", "syngenta", "nunhems"}:
                    merge_tracking_metadata(existing_item, item)
                desc_key = next((key for key in desc_keys if key in existing_item), None)

                # --- FIX: Smarter Description Merging ---
                if desc_key:
                    existing_desc = existing_item.get(desc_key, "")
                    new_desc = item.get(desc_key, "")
                    
                    # If we haven't already marked it as combined, prepare the base description
                    if "[COMBINED]" not in existing_desc:
                        # For HM Clause: Pick the LONGEST description. 
                        # This avoids cases where the first item has a truncated desc ("Pump...") 
                        # but the second item has the full one ("Pump... Pail 30 Ks").
                        best_desc = existing_desc
                        if len(new_desc) > len(existing_desc):
                            best_desc = new_desc
                        
                        if vendor == "hm_clause":
                            existing_item[desc_key] = f"{best_desc} [COMBINED]"
                        else:
                            # Standard logic for others
                            modified_desc = re.sub(r"\s+[\d,]+\s+\w+$", "", best_desc).strip()
                            existing_item[desc_key] = f"{modified_desc} [COMBINED]"
                
                existing_qty = float(existing_item.get("TotalQuantity", 0) or 0)
                existing_price = float(existing_item.get("TotalPrice", 0) or 0)
                
                existing_upcharge = float(existing_item.get("TotalUpcharge", 0) or 0)
                existing_discount = float(existing_item.get("TotalDiscount", 0) or 0)
                
                existing_item["TotalQuantity"] = existing_qty + current_qty
                existing_item["TotalPrice"] = existing_price + current_price
                
                existing_item["TotalUpcharge"] = existing_upcharge + current_upcharge
                existing_item["TotalDiscount"] = existing_discount + current_discount
                
                new_total_qty = existing_item["TotalQuantity"]
                new_total_price = existing_item["TotalPrice"]
                new_total_upcharge = existing_item["TotalUpcharge"]
                new_total_discount = existing_item["TotalDiscount"]
                
                cost_key = "USD_Actual_Cost_$"
                if cost_key not in existing_item:
                    cost_key = next((k for k in existing_item if "Cost" in k), "USD_Actual_Cost_$")

                if new_total_qty > 0:
                    if vendor == "sakata":
                        pkg_qty = None
                        desc = existing_item.get("VendorDescription", "")
                        if m_pkg := re.search(r"(\d+)(?=\s*[Mm]\b|\s*[Ll][Bb]\b|M$|LB$)", desc):
                            pkg_qty = int(m_pkg.group(1))

                        if pkg_qty and pkg_qty > 0:
                            total_seed_units = new_total_qty * pkg_qty
                            if total_seed_units > 0:
                                existing_item[cost_key] = round(new_total_price / total_seed_units, 4)
                    else:
                        if new_total_price:
                            #existing_item[cost_key] = round(new_total_price / new_total_qty, 4)
                            existing_item[cost_key] = round((new_total_price + new_total_upcharge - new_total_discount) / new_total_qty, 4)
            else:
                item["TotalQuantity"] = current_qty
                item["TotalPrice"] = current_price
                item["TotalUpcharge"] = current_upcharge
                item["TotalDiscount"] = current_discount
                unique_items_map[agg_key] = item
                processed_items_for_file.append(item)

        if processed_items_for_file:
            processed_grouped_results[filename] = processed_items_for_file

    return processed_grouped_results

@app.route("/api/items")
def api_items():
    from vendor_extractors.sakata import load_all_items
    if request.args.get("vendor") == "nunhems":
        token = session.get("user_token")
        if not token:
            return jsonify({"message": "Sign in to look up Nunhems items."}), 401
        return jsonify(load_all_items(
            environment=get_bc_env("nunhems"), company=BC_COMPANY, access_token=token,
        ))
    return jsonify(load_all_items())

@app.route("/bc-options")
def bc_options():
    po_raw = request.args.get("po", "").strip()
    app.logger.debug(f"BC lookup called with raw po = {po_raw!r}")

    if not po_raw:
        return jsonify([])

    m = re.search(r"\bPO[-\s]*(\d{5})\b", po_raw, re.IGNORECASE)
    if not m:
        app.logger.error("bc-options: could not parse a valid PO-##### from %r", po_raw)
        return jsonify([])

    po = f"PO-{m.group(1)}"
    app.logger.debug(f"bc-options: using normalized po = {po}")

    try:
        from vendor_extractors.sakata import get_po_items
        user_token = session.get("user_token")
        if request.args.get("vendor") == "nunhems":
            if not user_token:
                return jsonify({"message": "Sign in to look up Nunhems purchase orders."}), 401
            opts = get_po_items(po, user_token, environment=get_bc_env("nunhems"), company=BC_COMPANY)
        else:
            opts = get_po_items(po, user_token)
    except Exception as e:
        app.logger.error("bc-options lookup failed: %s", str(e))
        return jsonify([{"No": "ERROR", "Description": str(e)}])

    return jsonify(opts)

# Treatments cache
_treatments_cache = {}

@timed_func("load_treatments")
def load_treatments(endpoint: str, token: str, *, environment="Production") -> list[str]:
    cache_key = (environment, endpoint)
    if cache_key in _treatments_cache:
        return _treatments_cache[cache_key]
    
    # Validate token
    if not token_is_valid(token, environment=environment):
        cache = load_cache()
        msal_app = build_msal_app(cache)
        app.logger.warning(f"Invalid token for endpoint {endpoint}, attempting refresh")
        accounts = msal_app.get_accounts()
        if accounts:
            result = msal_app.acquire_token_silent(scopes=SCOPE_BC, account=accounts[0])
            if "access_token" in result:
                token = result["access_token"]
            else:
                app.logger.error(f"Silent token refresh failed: {result.get('error_description')}")
                return []
        else:
            app.logger.error("No accounts available for token refresh")
            return []

    url = (
        f"https://api.businesscentral.dynamics.com/v2.0/"
        f"{BC_TENANT}/{environment}/ODataV4/"
        f"Company('{BC_COMPANY}')/{endpoint}"
    )
    headers = {
        "Authorization": f"Bearer {token}",
        "Accept": "application/json"
    }
    try:
        resp = timed_get(url, headers=headers, timeout=15)
        rows = resp.json().get("value", [])
        treatments = [r["Treatment_Name"].strip() for r in rows if r.get("Treatment_Name")]
        _treatments_cache[cache_key] = treatments
        return treatments
    except requests.exceptions.RequestException as e:
        app.logger.error(f"Failed to load treatments from {endpoint}: {e}")
        return []

# Multiprocessing initializer
def init_worker(pkg_descs: list[str]):
    import vendor_extractors.sakata
    vendor_extractors.sakata._pkg_desc_list = pkg_descs

def _extract_hm_clause_file(path):
    try:
        return os.path.basename(path), extract_hm_clause_data(path)
    except Exception as e:
        app.logger.error(f"Error processing {path}: {e}")
        return os.path.basename(path), []

def _extract_seminis_file(path):
    try:
        # The Seminis extractor manages its own sub-files, so it just needs the main path
        return os.path.basename(path), extract_seminis_invoice_data(path)
    except Exception as e:
        app.logger.error(f"Error processing {path}: {e}")
        return os.path.basename(path), []
    
def _extract_nunhems_file(path):
    try:
        # The Nunhems extractor is designed to find its own related files in the same folder
        return os.path.basename(path), extract_nunhems_invoice_data(path)
    except Exception as e:
        app.logger.error(f"Error processing {path} for Nunhems: {e}")
        return os.path.basename(path), []
    
# Login required decorator
def login_required(f):
    @wraps(f)
    def wrapper(*args, **kwargs):
        if not session.get("user_token"):
            return redirect(url_for("sign_in"))
        return f(*args, **kwargs)
    return wrapper

@app.route("/sign-in")
def sign_in():
    if session.get("user_token") and token_is_valid(session.get("user_token")):
        return redirect(url_for("index"))

    cache = load_cache()
    msal_app = build_msal_app(cache)
    auth_url = msal_app.get_authorization_request_url(
        scopes=SCOPE_BC,
        redirect_uri=url_for("auth_callback", _external=True)
    )
    save_cache(cache)
    return redirect(auth_url)

@app.route(REDIRECT_PATH)
def auth_callback():
    
    if session.get("user_token"):
        app.logger.debug("User already signed in, skipping callback.")
        return redirect(url_for("index"))
    
    code = request.args.get("code")
    if not code:
        return render_template("message.html", title="Sign-in unsuccessful",
                               message="Authentication failed: No code received",
                               action_endpoint="sign_in", action_label="Try Signing In Again"), 400
    
    cache = load_cache()
    msal_app = build_msal_app(cache)
    
    result = msal_app.acquire_token_by_authorization_code(
        code=code,
        scopes=SCOPE_BC,
        redirect_uri=url_for("auth_callback", _external=True)
    )
    if "access_token" not in result:
        app.logger.error(f"Auth error: {result.get('error_description')}")
        return render_template("message.html", title="Sign-in unsuccessful",
                               message="Authentication failed",
                               action_endpoint="sign_in", action_label="Try Signing In Again"), 400
    
    session.permanent = True
    session["user_token"] = result["access_token"]
    session["user_name"] = result.get("id_token_claims", {}).get("name", "User")
    save_cache(cache)
    
    return redirect(url_for("index"))

@app.route("/sign-out")
def sign_out():
    user_name = session.get("user_name")
    clear_cache()
    session.clear()
    return redirect(url_for("sign_in", _external=True))

@app.route("/logout")
def logout():
    user_name = session.get("user_name")
    clear_cache()
    session.clear()
    return render_template("logout.html")

# --- NEW ROUTE for viewing detailed logs ---
@app.route("/logs")
@login_required
def logs():
    page = request.args.get('page', 1, type=int)
    logs, total_logs = db_logger.get_paginated_logs(page=page, per_page=50)
    stats = db_logger.get_log_stats()
    
    # Calculate total pages for pagination
    total_pages = (total_logs + 49) // 50
    
    return render_template("logs.html", 
                           logs=logs, 
                           stats=stats,
                           current_page=page,
                           total_pages=total_pages,
                           user_name=session.get("user_name"))

# Admin route to fix stats manually on production ---
@app.route("/fix-stats")
@login_required
def fix_stats():
    """Manual trigger to fix statistics synchronization issues."""
    message = db_logger.recalculate_stats()
    return render_template("message.html", title="Stats Maintenance", message=message,
                           action_endpoint="logs", action_label="Back to Logs")

def _citron_settings():
    environment = BC_ENV_DEFAULT.strip()
    company = urllib.parse.unquote(BC_COMPANY).strip()
    if not company or not re.fullmatch(r"sandbox[\w-]*", environment, re.IGNORECASE):
        return None
    return {
        "environment": environment,
        "company": company,
        "vendor_no": CITRON_VENDOR_NO,
        "account_no": CITRON_GL_ACCOUNT_NO,
    }


@app.context_processor
def citron_upload_availability():
    return {"citron_enabled": _citron_settings() is not None}


def _render_citron(invoice, token, *, error=None, result=None, status=200):
    card = {"invoice": invoice, "review_token": token, "error": error, "result": result}
    return render_template("results_citron.html", cards=[card], settings=_citron_settings()), status


def _review_citron_upload():
    settings = _citron_settings()
    if not settings:
        return _render_citron(None, None, error="Citron invoice processing is unavailable. Contact your administrator.", status=503)

    files = [file for file in request.files.getlist("pdfs") if file.filename]
    if not files:
        return _render_citron(None, None, error="Upload one or more Citron invoice PDFs.", status=400)

    documents = []
    remaining = CITRON_MAX_UPLOAD_BYTES
    for file in files:
        contents = file.read(remaining + 1)
        remaining -= len(contents)
        if remaining < 0:
            return _render_citron(None, None, error="Citron uploads must be 25 MB or smaller in total.", status=400)
        filename = Path(file.filename.replace("\\", "/")).name or "Uploaded file"
        documents.append((filename, contents, filename.lower().endswith(".pdf")))

    directory = Path(app.config["UPLOAD_FOLDER"]) / "citron"
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    cutoff = time.time() - CITRON_REVIEW_SECONDS
    for expired in directory.glob("review-*.pdf"):
        try:
            if expired.stat().st_mtime < cutoff:
                expired.unlink()
        except FileNotFoundError:
            pass
    owner = session.setdefault("citron_owner", uuid4().hex)
    cards = []
    for filename, contents, is_pdf in documents:
        try:
            if not is_pdf:
                raise ValueError("Upload a Citron invoice PDF for this file.")
            invoice = extract_citron_invoice(contents)
        except ValueError as exc:
            cards.append({"filename": filename, "error": str(exc)})
            continue

        invoice["filename"] = filename
        invoice["description"] = citron_service_description(invoice)
        with NamedTemporaryFile(dir=directory, prefix="review-", suffix=".pdf", delete=False) as stored:
            stored.write(contents)
        token = citron_review.dumps({"owner": owner, "file": Path(stored.name).name, "invoice": invoice})
        cards.append({"invoice": invoice, "review_token": token})

    status = 200 if any(card.get("invoice") for card in cards) else 400
    return render_template("results_citron.html", cards=cards, settings=settings), status


@app.post("/citron/create-draft")
@login_required
def create_citron_invoice():
    token = request.form.get("review_token", "")
    try:
        review = citron_review.loads(token, max_age=CITRON_REVIEW_SECONDS)
        if review["owner"] != session.get("citron_owner"):
            raise BadSignature("Wrong Citron review session")
    except BadSignature:
        return _render_citron(None, None, error="This review expired. Upload the Citron invoice again.", status=400)

    invoice = review["invoice"].copy()
    invoice["description"] = citron_service_description(invoice)
    settings = _citron_settings()
    if not settings:
        return _render_citron(invoice, token, error="Configure the Citron sandbox before creating invoices.", status=503)

    for field in ("invoice_date", "due_date"):
        invoice[field] = request.form.get(field, invoice[field])
    try:
        invoice_date = date.fromisoformat(invoice["invoice_date"])
        due_date = date.fromisoformat(invoice["due_date"])
        if due_date < invoice_date:
            raise ValueError("Due date precedes invoice date")
        invoice.update(invoice_date=invoice_date.isoformat(), due_date=due_date.isoformat())
    except ValueError:
        return _render_citron(invoice, token, error="Enter valid invoice and due dates. The due date must be on or after the invoice date.", status=400)

    pdf_path = Path(app.config["UPLOAD_FOLDER"]) / "citron" / review["file"]
    if not pdf_path.is_file():
        return _render_citron(None, None, error="This review expired. Upload the Citron invoice again.", status=400)
    try:
        access_token = refresh_bc_user_token()
        if not access_token:
            return _render_citron(invoice, token, error="Sign out of DocFlow, then sign in again before creating the invoice.", status=401)
        result = create_citron_draft(BC_TENANT, access_token, settings, invoice, pdf_path)
    except CitronDraftError as exc:
        return _render_citron(invoice, token, error=str(exc), status=502)
    except (requests.RequestException, OSError, ValueError, KeyError, TypeError):
        app.logger.warning("Could not confirm the Citron draft or attachment for invoice %s", invoice["number"])
        return _render_citron(invoice, token, error="Could not confirm the invoice or attachment. Retry to check Business Central for the existing invoice.", status=502)
    return _render_citron(invoice, token, result=result)


# Main route
@app.route("/", methods=["GET", "POST"])
@login_required
@timed_func("index handler")
def index():
    user_token = session.get("user_token")
    if request.method == "POST":
        vendor = request.form.get("vendor")
        if vendor == "citron":
            return _review_citron_upload()
        environment = get_bc_env(vendor) if vendor == "nunhems" else "Production"
        if vendor != "kamterter_us" and not token_is_valid(user_token, environment=environment):
            session.pop("user_token", None)
            session.pop("user_name", None)
            return redirect(url_for("sign_in"))

        files = request.files.getlist("pdfs")
                
        pdf_files = []
        for f in files:
            if f and f.filename.lower().endswith(".pdf"):
                safe_filename = secure_filename(f.filename)
                pdf_bytes = f.read()
                pdf_files.append((safe_filename, pdf_bytes))
                
                if vendor == "kamterter":
                    temp_path = os.path.join(app.config["UPLOAD_FOLDER"], safe_filename)
                    with open(temp_path, "wb") as temp_file:
                        temp_file.write(pdf_bytes)

        if not pdf_files:
            return render_template("message.html", title="Unable to process PDFs",
                                   message="No valid PDF files uploaded",
                                   action_endpoint="index", action_label="Back to Invoice Processor"), 400

        if vendor == "sakata":
            # Load shared data from Business Central
            pkg_descs = load_package_descriptions(user_token)
            treatments1 = load_treatments("Lot_Treatments_Card_Excel", user_token)
            treatments2 = load_treatments("Lot_Treatments_Card_2_Excel", user_token)

            from vendor_extractors.sakata import extract_sakata_data_from_bytes
            grouped_results = extract_sakata_data_from_bytes(pdf_files, token=user_token)
            
            # Aggregate duplicate lots
            final_grouped_results = aggregate_duplicate_lots(grouped_results, vendor = "sakata")

            # Flatten the results to find all unique PO numbers
            all_items = [item for items_list in final_grouped_results.values() for item in items_list]
            all_pos = set(item.get("PurchaseOrder") for item in all_items if item.get("PurchaseOrder"))

            if all_pos:
                try:
                    # Fetch BC options for all found POs at once
                    po_items = get_po_items("|".join(all_pos), user_token)
                    for item in all_items:
                        # The BCOptions are already populated by the extractor, but this ensures consistency
                        if item.get("PurchaseOrder"):
                            item["BCOptions"] = po_items
                        else:
                            item["BCOptions"] = []
                        
                        # Find the best matching BC item
                        vendor_desc = item.get("VendorDescription", "") # Corrected key from VendorItemDescription
                        item["SuggestedBCItemNo"] = find_best_bc_item_match(vendor_desc, item["BCOptions"], vendor=vendor)
                        
                except Exception as e:
                    app.logger.error(f"Failed to fetch PO items: {e}")
                    for item in all_items:
                        item["BCOptions"] = [{"No": "ERROR", "Description": str(e)}]

            return render_template(
                "results_sakata.html",
                items=final_grouped_results,
                treatments1=treatments1,
                treatments2=treatments2,
                pkg_descs=pkg_descs
            )
        
        elif vendor == "hm_clause":
            # 1. Load shared data from BC first
            pkg_descs = load_package_descriptions(user_token)
            treatments1 = load_treatments("Lot_Treatments_Card_Excel", user_token)
            treatments2 = load_treatments("Lot_Treatments_Card_2_Excel", user_token)

            grouped_results = extract_hm_clause_data_from_bytes(pdf_files)
            
            # Aggregate duplicate lots
            final_grouped_results = aggregate_duplicate_lots(grouped_results, vendor = "hm_clause")

            # 3. Create a flat list for post-processing
            all_items_flat = [item for items_list in final_grouped_results.values() for item in items_list]
            
            # 4. Fetch all PO data at once
            all_pos = set(item.get("PurchaseOrder") for item in all_items_flat if item.get("PurchaseOrder"))
            po_items_for_all = []
            if all_pos:
                try:
                    po_items_for_all = get_po_items("|".join(all_pos), user_token)
                except Exception as e:
                    app.logger.error(f"Failed to fetch PO items for HM Clause: {e}")
                    po_items_for_all = [{"No": "ERROR", "Description": str(e)}]
            
            # 5. Enrich each item with PO options and package description
            for item in all_items_flat:
                if item.get("PurchaseOrder"):
                    item["BCOptions"] = po_items_for_all
                else:
                    item["BCOptions"] = []
                    
                vendor_desc = item.get("VendorItemDescription", "")
                item["SuggestedBCItemNo"] = find_best_bc_item_match(vendor_desc, item["BCOptions"], vendor=vendor)
                
                # Find and add the best package description
                item["PackageDescription"] = find_best_hm_clause_package_description(vendor_desc, pkg_descs)
            
            # 6. Render the template
            return render_template(
                "results_hm_clause.html",
                items=final_grouped_results,
                treatments1=treatments1,
                treatments2=treatments2,
                pkg_descs=pkg_descs
            )

        elif vendor == "seminis":
            # 1. Load shared data from BC
            pkg_descs = load_package_descriptions(user_token)
            treatments1 = load_treatments("Lot_Treatments_Card_Excel", user_token)
            treatments2 = load_treatments("Lot_Treatments_Card_2_Excel", user_token)

            # 2. Call the new in-memory extractor directly
            grouped_results = extract_seminis_data_from_bytes(pdf_files, pkg_descs)
            prefill_tracking_numbers(grouped_results, pdf_files, vendor)
            
            # Aggregate duplicate lots
            final_grouped_results = aggregate_duplicate_lots(grouped_results, vendor = "seminis")
            
            # 3. Flatten results for post-processing
            all_items_flat = [item for items_list in final_grouped_results.values() for item in items_list]

            # 4. Fetch all PO data at once
            all_pos = set(item.get("PurchaseOrder") for item in all_items_flat if item.get("PurchaseOrder"))
            po_items_for_all = []
            if all_pos:
                try:
                    po_items_for_all = get_po_items("|".join(all_pos), user_token)
                except Exception as e:
                    app.logger.error(f"Failed to fetch PO items for Seminis: {e}")
                    po_items_for_all = [{"No": "ERROR", "Description": str(e)}]

            # 5. Enrich each item with BC options and package descriptions
            for item in all_items_flat:
                item["BCOptions"] = po_items_for_all if item.get("PurchaseOrder") else []
                vendor_desc = item.get("VendorItemDescription", "")
                item["SuggestedBCItemNo"] = find_best_bc_item_match(vendor_desc, item["BCOptions"], vendor=vendor)
                #item["PackageDescription"] = find_best_seminis_package_description(vendor_desc, pkg_descs)

            # 6. Render the template
            return render_template(
                "results_seminis.html",
                items=final_grouped_results,
                treatments1=treatments1,
                treatments2=treatments2,
                pkg_descs=pkg_descs
            )
        
        elif vendor == "nunhems":
            bc_environment = environment
            bc_target = {"environment": bc_environment, "company": BC_COMPANY}
            pkg_descs = load_package_descriptions(user_token, **bc_target)
            extraction_issues = []
            try:
                grouped_results = extract_nunhems_data_from_bytes(pdf_files, pkg_descs, issues=extraction_issues)
            except NunhemsInvoiceError as exc:
                grouped_results = {}
                extraction_issues.append(str(exc))
            if not grouped_results:
                return render_template(
                    "index.html", selected_vendor=vendor,
                    extraction_issues=extraction_issues or [
                        "No Nunhems invoice lines were found in the uploaded PDFs. Add the complete invoice PDF."
                    ],
                    kamterter_us_label=KAMTERTER_BC_TARGETS["kamterter_us"]["label"],
                ), 422
            for issue in extraction_issues:
                app.logger.warning("Nunhems extraction issue: %s", issue)
            treatments1 = load_treatments("Lot_Treatments_Card_Excel", user_token, environment=bc_environment)
            treatments2 = load_treatments("Lot_Treatments_Card_2_Excel", user_token, environment=bc_environment)

            prefill_tracking_numbers(grouped_results, pdf_files, vendor)
            
            # Aggregate duplicate lots
            final_grouped_results = aggregate_duplicate_lots(grouped_results, vendor = "nunhems")

            # 3. Create a flat list for post-processing
            all_items_flat = [item for items_list in final_grouped_results.values() for item in items_list]

            all_pos = {item["PurchaseOrder"] for item in all_items_flat if item.get("PurchaseOrder")}
            po_items_by_order = {}
            for po in all_pos:
                try:
                    po_items_by_order[po] = get_po_items(po, user_token, **bc_target)
                except Exception as e:
                    app.logger.error(f"Failed to fetch PO items for Nunhems: {e}")

            for item in all_items_flat:
                item["BCOptions"] = po_items_by_order.get(item.get("PurchaseOrder"), [])
                vendor_desc = item.get("VendorItemDescription", "")
                item["SuggestedBCItemNo"] = find_best_bc_item_match(
                    vendor_desc, item["BCOptions"], vendor=vendor,
                    variety=item.get("VendorVariety"), vendor_treatment=item.get("VendorTreatment") or "",
                )
            
            # 6. Render the template
            return render_template(
                "results_nunhems.html",
                items=final_grouped_results,
                treatments1=treatments1,
                treatments2=treatments2,
                pkg_descs=pkg_descs,
            )

        elif vendor == "syngenta":
            # 1. Load shared data from Business Central
            pkg_descs = load_package_descriptions(user_token)
            treatments1 = load_treatments("Lot_Treatments_Card_Excel", user_token)
            treatments2 = load_treatments("Lot_Treatments_Card_2_Excel", user_token)

            # 2. Extract Data using the new Syngenta module
            grouped_results = extract_syngenta_data_from_bytes(pdf_files, pkg_descs)
            prefill_tracking_numbers(grouped_results, pdf_files, vendor)
            
            # 3. Aggregate duplicates (combines split lots if any)
            final_grouped_results = aggregate_duplicate_lots(grouped_results, vendor="syngenta")

            # 4. Flatten results to process POs efficiently
            all_items_flat = [item for items_list in final_grouped_results.values() for item in items_list]
            
            # Keep item suggestions scoped to the extracted row's PO.
            all_pos = {item["PurchaseOrder"] for item in all_items_flat if item.get("PurchaseOrder")}
            po_items_by_order = {}
            for po in all_pos:
                try:
                    po_items_by_order[po] = get_po_items(po, user_token)
                except Exception as e:
                    app.logger.error(f"Failed to fetch PO items for Syngenta: {e}")

            for item in all_items_flat:
                item["BCOptions"] = po_items_by_order.get(item.get("PurchaseOrder"), [])

                # Find best match based on description
                vendor_desc = item.get("VendorItemDescription", "")
                item["SuggestedBCItemNo"] = find_best_bc_item_match(vendor_desc, item["BCOptions"], vendor=vendor)

            # 7. Render Template
            return render_template(
                "results_syngenta.html",
                items=final_grouped_results,
                treatments1=treatments1,
                treatments2=treatments2,
                pkg_descs=pkg_descs
            )
            
        elif vendor in KAMTERTER_EXTRACTORS:
            target = get_kamterter_bc_target(vendor)
            if not target:
                return render_template(
                    "message.html", title="US Sandbox unavailable",
                    message="Configure a US Sandbox environment for Kamterter.",
                    action_endpoint="index", action_label="Back to Invoice Processor",
                ), 400

            if vendor == "kamterter_us":
                if len({filename for filename, _ in pdf_files}) != len(pdf_files):
                    return render_template(
                        "message.html", title="Duplicate invoice filenames",
                        message="Rename the PDFs so each has a distinct filename, then upload them again.",
                        action_endpoint="index", action_label="Back to Invoice Processor",
                    ), 400
                try:
                    grouped_results = KAMTERTER_EXTRACTORS[vendor](
                        pdf_files, _kamterter_assembly_lookup(user_token)
                    )
                except requests.RequestException as exc:
                    status = exc.response.status_code if exc.response is not None else None
                    if status == 401:
                        session.pop("user_token", None)
                        session.pop("user_name", None)
                        return redirect(url_for("sign_in"))
                    app.logger.warning("US assembly lookup failed (HTTP status: %s)", status)
                    return render_template(
                        "message.html", title="Assembly lookup unavailable",
                        message="Check the KamterterPostedAssemblies and Assembly_Order_Excel services in Production-Holland.",
                        action_endpoint="index", action_label="Back to Invoice Processor",
                    ), 502
                for filename, pdf_bytes in pdf_files:
                    lines = grouped_results[filename]
                    if not lines[0].get("IsUSWarning"):
                        upload_id = uuid4().hex
                        lines[0]["UploadToken"] = kamterter_review.dumps({
                            "id": upload_id, "filename": filename, "total": lines[0]["InvoiceTotal"],
                            "invoice": lines[0]["VendorInvoiceNo"], "date": lines[0]["DocumentDate"],
                        })
                        with open(os.path.join(app.config["UPLOAD_FOLDER"], upload_id), "wb") as temporary:
                            temporary.write(pdf_bytes)
            else:
                grouped_results = KAMTERTER_EXTRACTORS[vendor](pdf_files)
            return render_template(
                "results_kamterter.html",
                items=grouped_results,
                bc_target=vendor,
                bc_destination_label=target["label"],
            )

        elif vendor == "kamterter_shipping":
            # ponytail: simple branch just renders grouped results; no temp-save, no BC calls
            grouped_results = extract_kamterter_shipping_data_from_bytes(pdf_files)
            return render_template("results_kamterter_shipping.html", items=grouped_results)

        else:
            for path in pdf_paths:
                try:
                    os.remove(path)
                except Exception as e:
                    app.logger.error(f"Could not delete {path}: {e}")
            return "Unsupported vendor selected", 400

    stats = db_logger.get_log_stats()
    return render_template(
        "index.html",
        user_name=session.get("user_name"),
        stats=stats,
        kamterter_us_label=KAMTERTER_BC_TARGETS["kamterter_us"]["label"],
    )


# --- Purchase Invoice Creation Route (Kamterter | OData V4) ---
@app.route("/create-purchase-invoice", methods=["POST"])
@login_required
@timed_func("create_purchase_invoice")
def create_purchase_invoice():
    data = request.get_json(force=True)
    app.logger.info(f"Received data for invoice creation: {data}")
    target_key = str(data.get("bc_target") or "").strip().lower()
    bc_target = get_kamterter_bc_target(target_key)
    if not bc_target:
        return jsonify({"message": "Invalid or missing Business Central target"}), 400

    purchase_lines = data.get("PurchaseLines", [])
    us_invoice = target_key == "kamterter_us"
    if data.get("UploadToken") and not us_invoice:
        return jsonify({"message": "This invoice review belongs to the US Sandbox."}), 400
    if us_invoice:
        try:
            review = kamterter_review.loads(str(data.get("UploadToken") or ""))
        except BadSignature:
            return jsonify({"message": "Upload and review the invoice again before creating it."}), 400
        upload_path = os.path.join(app.config["UPLOAD_FOLDER"], review["id"])
        submitted_path = upload_path + ".submitted"
        try:
            source_total = Decimal(review["total"])
            if not source_total.is_finite() or source_total <= 0 or not purchase_lines:
                raise ValueError
            for line in purchase_lines:
                quantity = Decimal(str(line["Quantity"]))
                unit_cost = Decimal(str(line["Direct_Unit_Cost"]))
                if (line["Type"] not in {"Resource", "G/L Account"} or not line["No"].strip()
                        or not quantity.is_finite() or quantity <= 0
                        or not unit_cost.is_finite() or unit_cost < 0
                        or unit_cost != unit_cost.quantize(UNIT_COST_PRECISION)):
                    raise ValueError
        except (InvalidOperation, ValueError, TypeError, KeyError, AttributeError):
            return jsonify({"message": "Review the invoice total, line numbers, quantities, and unit costs."}), 400

    bc_env = bc_target["environment"]
    bc_company = bc_target["company"]
    token = refresh_bc_user_token()
    if not token:
        return jsonify({"message": "Authentication token missing"}), 401

    # 2. Date Formatting
    bc_date = review["date"] if us_invoice else data.get("Document_Date")
    try:
        if bc_date and "/" in bc_date:
            bc_date = datetime.strptime(bc_date, "%m/%d/%Y").strftime("%Y-%m-%d")
    except Exception:
        pass

    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json"
    }
    
    # ==========================================
    # 3. NATIVE API ROUTE SETUP
    # ==========================================
    # Get the Company ID (GUID) required for native APIs
    company_url = f"https://api.businesscentral.dynamics.com/v2.0/{BC_TENANT}/{bc_env}/api/v2.0/companies"
    company_filter = f"name eq '{_odata_quote(bc_company)}'"
    comp_resp = requests.get(
        company_url,
        headers=headers,
        params={"$filter": company_filter},
    )
    
    if comp_resp.status_code != 200:
        app.logger.error(f"❌ Failed to fetch Company ID: {comp_resp.text}")
        return jsonify({"message": "Failed to fetch Company ID", "details": comp_resp.text}), 500

    companies = comp_resp.json().get("value") or []
    company_id = companies[0].get("id") if companies else None
    if not company_id:
        return jsonify({
            "message": f"Company '{bc_company}' not found in '{bc_env}'"
        }), 404

    # Build the Native API Base URL using Publisher/Group/Version from AL code
    api_base = (
        f"https://api.businesscentral.dynamics.com/v2.0/"
        f"{BC_TENANT}/{bc_env}/api/PVORA/VendorInvoiceAutomation/v2.0/"
        f"companies({company_id})"
    )
    
    # Use the EntitySetName defined in the AL Pages
    headers_url = f"{api_base}/PurchaseHeaders"
    lines_url = f"{api_base}/PurchaseLines"

    # 4. Create Header
    header_payload = {
        "Document_Type": "Invoice",
        "Vendor_Name": US_KAMTERTER_VENDOR if us_invoice else data.get("Buy_from_Vendor_Name"),
        "Vendor_Invoice_No": review["invoice"] if us_invoice else data.get("Vendor_Invoice_No"),
        # We try sending date here, but BC usually overwrites it
        "Document_Date": bc_date 
    }

    app.logger.info("=== CREATE PURCHASE HEADER REQUEST ===")
    app.logger.info(f"Payload: {json.dumps(header_payload, indent=2)}")
    
    if us_invoice:
        try:
            os.rename(upload_path, submitted_path)
        except FileNotFoundError:
            return jsonify({"message": "This upload is no longer available. Check Business Central for the invoice before submitting it again."}), 409
    header_resp = requests.post(headers_url, headers=headers, json=header_payload)
    
    if header_resp.status_code not in (200, 201):
        if us_invoice and 400 <= header_resp.status_code < 500:
            os.rename(submitted_path, upload_path)
        app.logger.error(f"❌ HEADER FAILED: {header_resp.status_code}")
        return jsonify({"message": "Header creation failed", "details": header_resp.text}), header_resp.status_code

    header_json = header_resp.json()
    document_no = header_json.get("No")
    system_id = header_json.get("SystemId")
    if us_invoice and not document_no:
        return jsonify({"message": "Business Central did not return an invoice number. Check for the invoice before retrying."}), 502
    draft_warnings = []
    
    # 4.5 PATCH THE DATE
    if bc_date and system_id:
        app.logger.info(f"=== PATCHING DOCUMENT DATE: {bc_date} ===")
        
        patch_url = f"{headers_url}(SystemId={system_id},Document_Type='Invoice',No='{document_no}')"
        
        app.logger.info(f"Patch URL: {patch_url}")
        
        patch_headers = headers.copy()
        patch_headers["If-Match"] = "*" 
        
        patch_payload = {"Document_Date": bc_date}
        
        patch_resp = requests.patch(patch_url, headers=patch_headers, json=patch_payload)
        
        if patch_resp.status_code in (200, 204):
             app.logger.info("✅ Date corrected successfully.")
        else:
             app.logger.warning(f"⚠️ Failed to patch date. BC Status: {patch_resp.status_code}")
             app.logger.warning(f"Response: {patch_resp.text}")
             if us_invoice:
                 draft_warnings.append(f"Check the document date in Business Central. The PDF date is {bc_date}.")

    app.logger.info(f"✅ Header Created & Verified: {document_no}")

    # 5. Create Lines
    app.logger.info(f"=== CREATE PURCHASE LINES (Count: {len(purchase_lines)}) ===")
    
    success_count = 0
    current_line_no = 10000 
    
    for idx, line in enumerate(purchase_lines, start=1):
        
        line_payload = {
            "Document_Type": "Invoice",
            "Document_No": document_no,
            "Line_No": current_line_no, 
            "Type": line["Type"],                 
            "No": line["No"],
            "Description": line.get("Description", ""),
            "Quantity": float(line["Quantity"]),
            "Direct_Unit_Cost": float(line["Direct_Unit_Cost"])
        }
        
        line_resp = requests.post(lines_url, headers=headers, json=line_payload)
        
        if line_resp.status_code in (200, 201):
            success_count += 1
            current_line_no += 10000
        else:
            app.logger.error(f"❌ Line {idx} Failed")
            app.logger.error(line_resp.text)
            
            # Attempt to parse the exact Business Central error message
            bc_error_msg = line_resp.text
            try:
                bc_error_json = line_resp.json()
                if "error" in bc_error_json and "message" in bc_error_json["error"]:
                    bc_error_msg = bc_error_json["error"]["message"]
            except Exception:
                pass # Fallback to raw text if it's not JSON
                
            failure = {
                "message": f"Failed to create Line {idx}",
                "details": bc_error_msg
            }
            if us_invoice:
                failure["No"] = document_no
            return jsonify(failure), line_resp.status_code

    app.logger.info(f"✅ FINISHED: {success_count} lines created successfully.")
    
    # ==========================================
    # 6. ATTACH THE PDF TO THE INVOICE
    # ==========================================
    filename = review["filename"] if us_invoice else data.get("Filename")
    pdf_attached = False
    if filename and system_id:
        filepath = submitted_path if us_invoice else os.path.join(app.config["UPLOAD_FOLDER"], secure_filename(filename))
        
        if os.path.exists(filepath):
            try:
                app.logger.info(f"=== ATTACHING PDF: {filename} ===")
                
                # Create the Attachment Metadata (Placeholder)
                attach_url = f"https://api.businesscentral.dynamics.com/v2.0/{BC_TENANT}/{bc_env}/api/v2.0/companies({company_id})/documentAttachments"
                attach_payload = {
                    "parentId": system_id,
                    "fileName": filename,
                    "parentType": "Purchase Invoice"
                }
                    
                meta_resp = requests.post(attach_url, headers=headers, json=attach_payload)
                
                if meta_resp.status_code in (200, 201):
                    attachment_id = meta_resp.json().get("id")
                    
                    # C. Upload the actual PDF bytes into the placeholder
                    content_url = f"{attach_url}({attachment_id})/attachmentContent"
                    content_headers = {
                        "Authorization": f"Bearer {token}",
                        "Content-Type": "application/pdf",
                        "If-Match": "*" # Required by BC to overwrite the empty stream
                    }
                    
                    with open(filepath, "rb") as pdf_file:
                        upload_resp = requests.patch(content_url, headers=content_headers, data=pdf_file)
                        
                    if upload_resp.status_code in (200, 204):
                        pdf_attached = True
                        app.logger.info(f"✅ PDF Attached successfully to Invoice {document_no}")
                    else:
                        app.logger.error(f"❌ Failed to upload PDF content: {upload_resp.text}")
                else:
                    app.logger.error(f"❌ Failed to create attachment metadata: {meta_resp.text}")
            except Exception as e:
                app.logger.error(f"❌ Exception attaching PDF: {str(e)}")
            finally:
                # D. Delete the temporary file so your server doesn't fill up
                try:
                    os.remove(filepath)
                    app.logger.info(f"🗑️ Deleted temporary file: {filepath}")
                except Exception as e:
                    app.logger.error(f"⚠️ Could not delete temp file {filepath}: {e}")
                    
    result = {
        "message": "Purchase invoice created",
        "No": document_no,
        "lines_created": success_count
    }
    if us_invoice:
        if not pdf_attached:
            draft_warnings.append("Attach the source PDF to the invoice in Business Central.")
        result["warnings"] = draft_warnings
    return jsonify(result), 201

# --- Kamterter Shipping: sandbox-only OData update route ---
@app.route("/update-kamterter-shipping-report", methods=["POST"])
@login_required
@timed_func("update_kamterter_shipping_report")
def update_kamterter_shipping_report():
    """
    POST JSON {customer_po, est_date_from_treater}
    - Always targets SANDBOX-25C and Company('Stokes%20Seeds%20Limited')
    - GET Assembly_Order_Excel filtered by TMG_CustomerPO
    - Expect exactly one row; extract Document_Type, No, @odata.etag
    - PATCH Est_Date_from_Treater using If-Match with etag
    - On 412, refetch once and retry with new etag
    """
    data = request.get_json(force=True) or {}
    customer_po = str(data.get("customer_po", "")).strip()
    est_date_raw = str(data.get("est_date_from_treater", "")).strip()

    if not customer_po or not est_date_raw:
        return jsonify({"error": "Missing customer_po or est_date_from_treater"}), 400

    # Validate date with stdlib date.fromisoformat
    from datetime import date as _date
    try:
        est_date = _date.fromisoformat(est_date_raw).isoformat()
    except Exception:
        return jsonify({"error": "Invalid est_date_from_treater"}), 400

    # Acquire/refetch token using existing MSAL silent pattern
    token = session.get("user_token")
    cache = load_cache()
    msal_app = build_msal_app(cache)
    accounts = msal_app.get_accounts()
    if accounts:
        result = msal_app.acquire_token_silent(scopes=SCOPE_BC, account=accounts[0])
        if result and "access_token" in result:
            token = result["access_token"]
            session["user_token"] = token
            save_cache(cache)

    if not token:
        return jsonify({"error": "Authentication token missing"}), 401

    # Hard-coded SANDBOX-25C OData base. Do NOT use get_bc_env(), do NOT hit Production.
    odata_base = (
        f"https://api.businesscentral.dynamics.com/v2.0/"
        f"{BC_TENANT}/SANDBOX-25C/ODataV4/"
        f"Company('Stokes%20Seeds%20Limited')"
    )

    headers = {
        "Authorization": f"Bearer {token}",
        "Accept": "application/json",
    }

    # GET exact assembly order by customer PO
    filter_po = _odata_quote(customer_po)
    list_url = f"{odata_base}/Assembly_Order_Excel?$filter=TMG_CustomerPO eq '{filter_po}'"

    get_resp = requests.get(list_url, headers=headers)
    if get_resp.status_code != 200:
        return jsonify({
            "error": "Failed to query Assembly_Order_Excel",
            "customer_po": customer_po,
            "details": _bc_error_message(get_resp)
        }), get_resp.status_code

    rows = (get_resp.json() or {}).get("value", [])
    if len(rows) != 1:
        # ponytail: simple guard; avoid PATCH on ambiguous or missing rows
        return jsonify({
            "error": "Expected exactly one match",
            "count": len(rows),
            "customer_po": customer_po
        }), 400

    row = rows[0]
    document_type = row.get("Document_Type")
    no = row.get("No")
    etag = row.get("@odata.etag") or row.get("odata.etag") or row.get("etag")
    if not (document_type and no and etag):
        return jsonify({"error": "Missing keys in matched record"}), 500

    def _do_patch(_etag: str) -> requests.Response:
        patch_url = (
            f"{odata_base}/Assembly_Order_Excel("
            f"Document_Type='{_odata_quote(document_type)}',"
            f"No='{_odata_quote(no)}')"
        )
        patch_headers = {
            "Authorization": f"Bearer {token}",
            "Accept": "application/json",
            "Content-Type": "application/json",
            "If-Match": _etag,
        }
        payload = {"Est_Date_from_Treater": est_date}
        return requests.patch(patch_url, headers=patch_headers, json=payload)

    patch_resp = _do_patch(etag)
    if patch_resp.status_code == 412:
        # Precondition Failed (stale etag) -> refetch once and retry with new etag
        refetch = requests.get(list_url, headers=headers)
        if refetch.status_code == 200:
            r2 = (refetch.json() or {}).get("value", [])
            if len(r2) == 1:
                new_etag = r2[0].get("@odata.etag") or r2[0].get("odata.etag") or r2[0].get("etag")
                if new_etag:
                    patch_resp = _do_patch(new_etag)

    if patch_resp.status_code not in (200, 204):
        return jsonify({
            "error": "Failed to update Est_Date_from_Treater",
            "customer_po": customer_po,
            "document_type": document_type,
            "no": no,
            "details": _bc_error_message(patch_resp)
        }), patch_resp.status_code

    return jsonify({
        "success": True,
        "customer_po": customer_po,
        "document_type": document_type,
        "no": no,
        "est_date_from_treater": est_date,
    })
    
# Lot creation endpoint
@app.route("/create-lot", methods=["POST"])
@login_required
@timed_func("create_lot")
def create_lot():

    # Silent MSAL refresh on every create_lot call
    cache = load_cache()
    msal_app = build_msal_app(cache)
    accounts = msal_app.get_accounts()
    if accounts:
        result = msal_app.acquire_token_silent(
            scopes=SCOPE_BC,
            account=accounts[0]
        )
        if "access_token" in result:
            session["user_token"] = result["access_token"]
            app.logger.info("Token refreshed successfully")
            save_cache(cache)
        else:
            app.logger.error("Silent token refresh failed: %s", result.get("error_description", "No details"))
            session.pop("user_token", None)
            session.pop("user_name", None)
            return redirect(url_for("sign_in"))
    else:
        app.logger.warning("No accounts found for silent token refresh")
        session.pop("user_token", None)
        session.pop("user_name", None)
        return redirect(url_for("sign_in"))
    
    def normalize_text(val):
        if val is None:
            return ""
        val_str = str(val).strip()
        return "" if val_str.lower() == "none" else val_str

    data = request.get_json(silent=True) or {}
    vendor = normalize_text(data.get("vendor"))
    print(f"Received data for lot creation: {data}")
    def parse_decimal(val):
        s = str(val or "").strip()
        if not s or s.lower() == "none":
            return None
        try:
            return float(s)
        except ValueError:
            return None
    
    def parse_integer(val):
        s = str(val or "").strip()
        if not s or s.lower() == "none":
            return None
        try:
            # Convert to float first to handle decimals (e.g., "123.0")
            return int(float(s))
        except (ValueError, TypeError):
            return None
    
    # Extract and normalize all fields
    item_no        = normalize_text(data.get("BCItemNo"))
    vendor_lot     = normalize_text(data.get("VendorLotNo"))
    vendor_batch   = normalize_text(data.get("VendorBatchLot"))
    inbound_tracking_no = normalize_text(data.get("InboundTrackingNo"))
    if len(inbound_tracking_no) > 100:
        return jsonify({
            "status": "error",
            "message": "Inbound Tracking # must be 100 characters or fewer."
        }), 400
    country        = normalize_text(data.get("OriginCountry"))
    td1            = normalize_text(data.get("TreatmentsDescription"))
    td2_text       = normalize_text(data.get("TreatmentsDescription2"))
    seed_size      = normalize_text(data.get("SeedSize"))
    raw_sprout     = normalize_text(data.get("SproutCount"))
    ktt            = normalize_text(data.get("KTT"))
    seed_count     = parse_decimal(data.get("SeedCount"))
    germ_pct       = normalize_text(data.get("CurrentGerm"))
    pure           = parse_decimal(data.get("Purity"))
    inert          = parse_decimal(data.get("Inert"))
    grower_germ    = parse_decimal(data.get("GrowerGerm"))
    usd_cost_val   = parse_decimal(data.get("USD_Actual_Cost_$"))
    raw_quantity = normalize_text(data.get("TotalQuantity"))
    if vendor.lower() == "nunhems" and raw_quantity:
        original_received_qty = parse_decimal(raw_quantity)
        if original_received_qty is None or not isfinite(original_received_qty):
            return jsonify({"status": "error", "message": "Original Received Qty. must be a number."}), 400
        if original_received_qty.is_integer():
            original_received_qty = int(original_received_qty)
    else:
        original_received_qty = parse_integer(data.get("TotalQuantity"))

    raw_date            = normalize_text(data.get("CurrentGermDate"))
    raw_grower_date     = normalize_text(data.get("GrowerGermDate"))

    raw_customer_po = normalize_text(data.get("CustomerPO"))
    customer_po = normalize_customer_po(raw_customer_po)
    if raw_customer_po and not customer_po:
        return jsonify({
            "status": "error",
            "message": "Customer PO must contain exactly one five-digit PO number."
        }), 400

    try:
        gp_certification_outstanding = parse_optional_boolean(data.get("GPCertificationOutstanding"))
        underweight_exemption = parse_optional_boolean(data.get("UnderWeightExemption"))
        germ_sample_required = parse_optional_boolean(data.get("GermSampleRequired"))
    except ValueError as exc:
        return jsonify({"status": "error", "message": str(exc)}), 400

    pkg_desc_val   = normalize_text(data.get("PackageDescription"))

    germ_date_iso = normalize_lot_date(raw_date)
    grower_germ_date_iso = normalize_lot_date(raw_grower_date)
    if raw_date and not germ_date_iso:
        date_label = "Germ Date" if vendor.lower() == "nunhems" else "Current Germ Date"
        return jsonify({
            "status": "error",
            "message": f"{date_label} must be MM/DD/YYYY, MM/DD/YY, or YYYY-MM-DD."
        }), 400
    if raw_grower_date and not grower_germ_date_iso:
        return jsonify({
            "status": "error",
            "message": "Certificate Germ Date must be MM/DD/YYYY, MM/DD/YY, or YYYY-MM-DD."
        }), 400

    treated = "Yes" if td1 and td1.lower() != "untreated" else "No"
    if raw_sprout:
        td2_text = f"SPROUT COUNT-{raw_sprout}" + (", " + td2_text if td2_text else "")
    td2 = td2_text
    
    pkg_desc_val = data.get("PackageDescription")
    
    lot_no = 'AUTO'

    raw_payload = {
        "Item_No":                     item_no,
        "Lot_No":                      lot_no,
        "TMG_Vendor_Lot_No":           vendor_lot,
        "TMG_Vendor_Batch_No":         vendor_batch,
        "TMG_Country_Of_Origin":       country,
        "TMG_Treatment_Description":   td1,
        "TMG_Treatment_Description_2": td2,
        "TMG_Seed_Size":               seed_size,
        "TMG_Seed_Count":              seed_count,
        "TMG_Grower_Germ_Percent":     grower_germ,
        "TMG_GrowerGermDate":          grower_germ_date_iso,
        "TMG_Current_Germ":            germ_pct,
        "TMG_Germ_Date":               germ_date_iso,
        "TMG_Purity":                  pure,
        "TMG_Inert":                   inert,
        "TMG_Treated":                 treated,
        "KTT":                         ktt,
        "OriginalReceivedQty":         original_received_qty,
        "TMG_USD_Actual_Cost":         usd_cost_val,
        "TMG_PackageDesc":             pkg_desc_val
    }

    payload = {k: v for k, v in raw_payload.items() if v != None}

    app.logger.info("Extracted data: %s", data)
    app.logger.info("Raw payload: %s", raw_payload)
    app.logger.info("Prepared payload for BC: %s", payload)
    
    bc_url = (
        f"https://api.businesscentral.dynamics.com/v2.0/"
        f"{BC_TENANT}/{get_bc_env(vendor)}/ODataV4/"
        f"Company('{BC_COMPANY}')/Lot_Info_Card"
    )
    headers = {
        "Authorization": f"Bearer {session.get('user_token')}",
        "Content-Type": "application/json",
        "Prefer": "odata.maxversion=4.0;IEEE754Compatible=true"
    }

    try:
        resp = timed_post(bc_url, json=payload, headers=headers)
        resp.raise_for_status()
        lot_data = resp.json()
        
        # --- NEW DEBUGGING LOGS ---
        app.logger.info("============== BC RESPONSE DEBUG ==============")
        app.logger.info(f"Status Code: {resp.status_code}")
        app.logger.info(f"Created Lot No: {lot_data.get('Lot_No')}")
        app.logger.info(f"Returned Treatment 1: {lot_data.get('TMG_Treatment_Description')}")
        app.logger.info(f"Returned Treatment 2: {lot_data.get('TMG_Treatment_Description_2')}")
        app.logger.info("Full Response Body:")
        app.logger.info(lot_data)
        app.logger.info("===============================================")
        # --------------------------
        
        generated_lot_no = normalize_text(lot_data.get("Lot_No"))
        created_item_no = normalize_text(lot_data.get("Item_No")) or item_no
        variant_code = normalize_text(lot_data.get("Variant_Code"))

        if not generated_lot_no:
            app.logger.error(
                "Business Central reported a successful lot creation without returning Lot_No"
            )
            return jsonify({
                "status": "error",
                "message": (
                    "Business Central reported success but did not return the new lot number. "
                    "Check Business Central before retrying to avoid creating a duplicate lot."
                ),
            }), 502

        # Lot_Info_Card does not expose the manual lot setup fields. Update
        # them through the full lot-card service, which is also used here to
        # reapply both germ dates through the same validations as the BC page.
        followup_payload = {
            "Germ_Date": germ_date_iso,
            "TMG_GrowerGermDate": grower_germ_date_iso,
            "Customer_PO": customer_po or None,
            "G_x0026_P_Certification_Outstanding": gp_certification_outstanding,
            "Under_Weight_Exemption": underweight_exemption,
            "Germ_Sample_Required": germ_sample_required,
            "Inbound_Tracking_No": inbound_tracking_no or None,
        }
        followup_payload = {
            key: value for key, value in followup_payload.items() if value is not None
        }

        if followup_payload:
            lot_details_url = (
                f"https://api.businesscentral.dynamics.com/v2.0/"
                f"{BC_TENANT}/{get_bc_env(vendor)}/ODataV4/"
                f"Company('{BC_COMPANY}')/Lot_No_Information_Card_Excel("
                f"Item_No='{_odata_quote(created_item_no)}',"
                f"Variant_Code='{_odata_quote(variant_code)}',"
                f"Lot_No='{_odata_quote(generated_lot_no)}')"
            )
            try:
                followup_resp = timed_patch(
                    lot_details_url,
                    json=followup_payload,
                    headers={**headers, "If-Match": "*"},
                )
            except requests.exceptions.RequestException as exc:
                app.logger.error(
                    "Lot %s was created, but its lot-card update could not be confirmed: %s",
                    generated_lot_no,
                    exc,
                )
                return jsonify({
                    "status": "partial",
                    "Lot_No": generated_lot_no,
                    "message": (
                        f"Lot {generated_lot_no} was created, but the germ dates and "
                        "lot setup fields could not be confirmed because the follow-up "
                        "request failed. Check this lot in Business Central before retrying."
                    ),
                }), 502
            if followup_resp.status_code not in (200, 204):
                details = _bc_error_message(followup_resp)
                app.logger.error(
                    "Lot %s was created, but its lot-card fields could not be updated: %s",
                    generated_lot_no,
                    details,
                )
                return jsonify({
                    "status": "partial",
                    "Lot_No": generated_lot_no,
                    "message": (
                        f"Lot {generated_lot_no} was created, but the germ dates and "
                        f"lot setup fields could not be updated: {details}"
                    ),
                }), 502

        return jsonify({"status": "success", "Lot_No": generated_lot_no})
        #return jsonify({"status": "success"})
    except requests.exceptions.HTTPError as e:
        app.logger.error("HTTP error creating lot: %d - %s", e.response.status_code, e.response.text)
        if e.response.status_code == 401:
            session.pop("user_token", None)
            session.pop("user_name", None)
            return redirect(url_for("sign_in"))
        return jsonify({"status": "error", "message": e.response.text}), e.response.status_code
    except Exception as e:
        app.logger.error("Unexpected error creating lot: %s", str(e))
        return jsonify({"status": "error", "message": str(e)}), 500

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5001, debug=False)

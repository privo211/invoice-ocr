# # vendor_extractors/nunhems.py
# import math
# import os
# import re
# import json
# import fitz  # PyMuPDF
# import requests
# import time
# import pycountry
# from datetime import datetime
# from difflib import get_close_matches
# from typing import List, Dict, Any, Union, Tuple
# from db_logger import log_processing_event

# # Azure credentials from environment variables
# AZURE_ENDPOINT = os.getenv("AZURE_ENDPOINT")
# AZURE_KEY = os.getenv("AZURE_KEY")

# def convert_to_alpha2(country_value: str) -> str:
#     """Converts a country name or code to the ISO Alpha-2 format."""
#     if not country_value: return ""
#     country_value = country_value.strip()
#     if len(country_value) == 2: return country_value.upper()
#     try:
#         return pycountry.countries.lookup(country_value).alpha_2
#     except LookupError:
#         return country_value

# def _extract_text_with_azure_ocr(pdf_content: bytes) -> List[str]:
#     """Sends PDF content (bytes) to Azure Form Recognizer for OCR."""
#     if not AZURE_ENDPOINT or not AZURE_KEY:
#         raise ValueError("Azure OCR credentials are not set in environment variables.")
    
#     headers = {"Ocp-Apim-Subscription-Key": AZURE_KEY, "Content-Type": "application/pdf"}
#     response = requests.post(
#         f"{AZURE_ENDPOINT}formrecognizer/documentModels/prebuilt-layout:analyze?api-version=2023-07-31",
#         headers=headers, data=pdf_content
#     )
#     if response.status_code != 202:
#         raise RuntimeError(f"OCR request failed: {response.text}")

#     op_url = response.headers["Operation-Location"]
#     for _ in range(30):
#         time.sleep(1.5)
#         result = requests.get(op_url, headers={"Ocp-Apim-Subscription-Key": AZURE_KEY}).json()
#         if result.get("status") == "succeeded":
#             return [ln.get("content", "").strip() for page in result["analyzeResult"]["pages"] for ln in page["lines"] if ln.get("content", "").strip()]
#         if result.get("status") == "failed":
#             raise RuntimeError("OCR analysis failed")
#     raise TimeoutError("OCR timed out")

# def _extract_lines_with_info(source: bytes) -> Tuple[List[str], Dict]:
#     """Extracts text lines and metadata (method, page_count)."""
#     info = {'method': 'PyMuPDF', 'page_count': 0}
#     try:
#         doc = fitz.open(stream=source, filetype="pdf")
#         info['page_count'] = doc.page_count
#         if any(page.get_text().strip() for page in doc):
#             lines = [l.strip() for page in doc for l in page.get_text().split("\n") if l.strip()]
#             doc.close()
#             return lines, info
#         doc.close()
#     except Exception:
#         pass

#     # Fallback to OCR
#     info['method'] = 'Azure OCR'
#     lines = _extract_text_with_azure_ocr(source)
#     return lines, info

# def _extract_nunhems_quality_data(pdf_files: List[Tuple[str, bytes]]) -> Dict[str, Dict]:
#     """Extracts data from Nunhems NAL Quality Certificate PDFs."""
#     quality_map = {}
#     for filename, pdf_bytes in pdf_files:
#         lines, _ = _extract_lines_with_info(pdf_bytes)
#         if not any("Quality Certificate" in ln for ln in lines):
#             continue

#         current_lot = None
#         i = 0
#         while i < len(lines):
#             ln = lines[i]
            
#             # Identify Lot
#             found_lot = None
#             if re.search(r"Lot[/ ]*Batch number", ln, re.IGNORECASE):
#                 if m := re.search(r"(\d{11})", ln): found_lot = m.group(1)
#                 elif i + 1 < len(lines) and (m := re.search(r"(\d{11})", lines[i + 1])): found_lot = m.group(1)
#                 elif i + 2 < len(lines) and (m := re.search(r"(\d{11})", lines[i + 2])): found_lot = m.group(1)
            
#             if found_lot:
#                 current_lot = found_lot
#                 quality_map.setdefault(current_lot, {})
            
#             if current_lot:
#                 # Purity & Inert
#                 if re.match(r"Pure\s*seeds?", ln, re.IGNORECASE):
#                     found_floats = []
#                     for j in range(i+1, min(i+10, len(lines))):
#                         if "Lot/Batch" in lines[j] or "Remarks:" in lines[j]: break
#                         matches = re.findall(r"(\d{1,3}(?:\.\d+)?)%?", lines[j])
#                         for m in matches:
#                             try: found_floats.append(float(m))
#                             except: pass
                    
#                     if len(found_floats) >= 1:
#                         pure = found_floats[0]
#                         inert = found_floats[1] if len(found_floats) > 1 else 0.0
#                         if pure == 100.0:
#                             pure = 99.99
#                             inert = 0.01
#                         quality_map[current_lot]["Purity"] = pure
#                         quality_map[current_lot]["Inert"] = inert

#                 # Certificate Germ Date
#                 if m := re.match(r"Date:\s*([A-Za-z]+\s+\d{1,2},\s*\d{4})", ln):
#                     dt = datetime.strptime(m.group(1), "%B %d, %Y")
#                     quality_map[current_lot]["GrowerGermDate"] = dt.strftime("%m/%d/%Y")

#                 # Certificate Germ %
#                 if "Normal seedlings" in ln:
#                     for j in range(i+1, min(i+6, len(lines))):
#                         if "Lot/Batch" in lines[j]: break
#                         if percent_match := re.search(r"(\d+)%", lines[j]):
#                             quality_map[current_lot]["GrowerGerm"] = int(percent_match.group(1))
#                             break
#             i += 1
#     return quality_map

# def _extract_nunhems_germ_data(pdf_files: List[Tuple[str, bytes]]) -> Dict[str, Dict]:
#     """Parses Nunhems Germ Confirmation Letter (Test Date Confirmation)."""
#     germ_data = {}
#     for filename, pdf_bytes in pdf_files:
#         lines, _ = _extract_lines_with_info(pdf_bytes)
#         if not any("Test Date Confirmation" in ln for ln in lines):
#             continue
        
#         for i, line in enumerate(lines):
#             # Look for 11-digit lot numbers in the table
#             if m := re.search(r"\b(\d{11})\b", line):
#                 lot = m.group(1)
#                 context = " ".join(lines[i:i+5]) # Read ahead for values
                
#                 germ, germ_date = None, None
#                 # Extract Germ % (e.g. 92%)
#                 if g := re.search(r"(\d+)%", context): 
#                     germ = int(g.group(1))
                
#                 # Extract Date (e.g. 5/2025 -> 05/01/2025)
#                 # Matches M/YYYY or MM/YYYY
#                 if d := re.search(r"\b(\d{1,2})/(\d{4})\b", context):
#                     month, year = d.groups()
#                     germ_date = f"{int(month):02d}/01/{year}"
                
#                 if germ or germ_date:
#                      germ_data[lot] = {"Germ": germ, "GermDate": germ_date}
#     return germ_data

# def _extract_nunhems_packing_data(pdf_files: List[Tuple[str, bytes]]) -> Dict[str, Dict]:
#     """Extracts Lot, SeedCount, SeedForm, and SeedSize from Packing Lists."""
#     packing_data = {}
#     for filename, pdf_bytes in pdf_files:
#         lines, _ = _extract_lines_with_info(pdf_bytes)
#         if not any("PACKING LIST" in ln.upper() for ln in lines):
#             continue
            
#         for i, line in enumerate(lines):
#             if lot_match := re.search(r"\b(\d{11})\b", line):
#                 lot = lot_match.group(1)
#                 packing_data.setdefault(lot, {})
                
#                 # Search window around the lot number (backward and forward)
#                 start_win = max(0, i - 15)
#                 end_win = min(len(lines), i + 15)
#                 window_lines = lines[start_win:end_win]
#                 window_text = " ".join(window_lines)

#                 # 1. Seed Count (S/C)
#                 if match := re.search(r"S/C\s*([\d,]+)", window_text, re.IGNORECASE):
#                     packing_data[lot]["SeedCount"] = int(match.group(1).replace(",", ""))
#                 elif match := re.search(r"([\d,]+)\s*LBS", window_text): # Fallback
#                      packing_data[lot]["SeedCount"] = int(match.group(1).replace(",", ""))

#                 # 2. Seed Size
#                 # Looks for typical size patterns like "1.75-2.00", "2.0-2.25", "LR", "MED"
#                 size_match = re.search(r"\b(\d\.\d{1,2}\s*-\s*\d\.\d{1,2})\b", window_text)
#                 if not size_match:
#                     size_match = re.search(r"\b(LR|MR|LL|LF|MF|MD|SM|MED|LGE)\b", window_text)
                
#                 if size_match:
#                     packing_data[lot]["SeedSize"] = size_match.group(1)

#                 # 3. Seed Form
#                 # Looks for keywords like PRECISUN, PELLET, INCRUSTED, RAW, PRIMED
#                 form_keywords = ["PRECISUN", "PELLET", "INCRUSTED", "RAW", "PRIMED", "TREATED"]
#                 for keyword in form_keywords:
#                     if keyword in window_text.upper():
#                         packing_data[lot]["ProductForm"] = keyword
#                         break

#     return packing_data

# def _process_customs_invoice(lines: List[str], quality_map: dict, germ_map: dict, packing_map: dict, pkg_desc_list: list[str]) -> List[Dict]:
#     """
#     Parses the 'Customs Invoice' format (identified by 'CONSIGNEE' or 'CUSTOMS INVOICE').
#     Extracts pricing, PO, and links lots to auxiliary data.
#     """
#     text_content = "\n".join(lines)
#     items = []

#     # 1. Extract Header Info
#     vendor_invoice_no = None
#     if m := re.search(r"Invoice\s+(?:No\.?|Number)[:\s]+([\w-]+)", text_content, re.IGNORECASE):
#         vendor_invoice_no = m.group(1)

#     po_number = None
#     # Look for PO in various formats
#     if m := re.search(r"PO\s*[:#]?\s*(\d{5,})", text_content, re.IGNORECASE):
#         po_number = f"PO-{m.group(1)}"
#     elif m := re.search(r"Purchase\s*Order\s*[:#]?\s*(\d{5,})", text_content, re.IGNORECASE):
#         po_number = f"PO-{m.group(1)}"

#     # 2. Find Item Blocks using Lot Number (11 digits) as an anchor
#     # We iterate through the text looking for lines containing a Lot Number.
#     # Then we scan backwards/forwards for Description, Price, etc.
    
#     # Identify lines with a Lot Number
#     lot_indices = [i for i, ln in enumerate(lines) if re.search(r"\b\d{11}\b", ln)]

#     for idx in lot_indices:
#         lot_line = lines[idx]
#         vendor_lot = re.search(r"\b(\d{11})\b", lot_line).group(1)
        
#         # Define a context window around the lot line
#         start_idx = max(0, idx - 10)
#         end_idx = min(len(lines), idx + 10)
#         context_lines = lines[start_idx:end_idx]
#         context_text = "\n".join(context_lines)

#         # A. Description (e.g. "LEEK KRYPTON F1 100,000 SDS")
#         # Look for lines above the lot that contain species/variety names
#         description = ""
#         for i in range(idx - 1, max(0, idx - 5), -1):
#             line = lines[i]
#             # Simple heuristic: Ends with "SDS" or has caps
#             if "SDS" in line.upper() or "SEEDS" in line.upper():
#                 description = line.strip()
#                 break
#         if not description: description = f"Item for Lot {vendor_lot}"

#         # B. Origin
#         origin_country = None
#         if m := re.search(r"\b([A-Z]{2})\s+Origin", context_text, re.IGNORECASE):
#             origin_country = convert_to_alpha2(m.group(1))
#         elif m := re.search(r"Origin\s*[:\.]?\s*([A-Za-z]+)", context_text, re.IGNORECASE):
#             origin_country = convert_to_alpha2(m.group(1))

#         # C. Treatment
#         treatment = "Untreated"
#         if "TREATED" in context_text.upper():
#             treatment = "Treated" # Or try to extract specific chemical if visible
#         elif "UNTREATED" in context_text.upper():
#             treatment = "Untreated"

#         # D. Pricing & Quantity
#         # Strategy: Look for "Price" line or "Amount" line in context
#         # Example line: "3 EA ... 5,523.00"
#         total_price = 0.0
#         line_qty = 0
        
#         # Regex to find: Qty (int) ... Price (float)
#         # Matches: "3 EA ... 5,523.00" or "3 ... 5523.00"
#         price_qty_match = re.search(r"\b(\d+)\s*(?:EA|PC|UN)?\s+.*?([\d,]+\.\d{2})", context_text)
#         if price_qty_match:
#             line_qty_raw = int(price_qty_match.group(1))
#             total_price = float(price_qty_match.group(2).replace(",", ""))
            
#             # E. Calculate Original Received Qty (in Thousands/KS)
#             # Logic: If description says "100,000 SDS" and Qty is 3 => 300,000 seeds => 300 KS
#             pkg_size_seeds = 0
#             if m_pkg := re.search(r"([\d,]+)\s*SDS", description, re.IGNORECASE):
#                 pkg_size_seeds = int(m_pkg.group(1).replace(",", ""))
            
#             if pkg_size_seeds > 0:
#                 total_ks_qty = (line_qty_raw * pkg_size_seeds) / 1000
#                 total_qty = total_ks_qty
#             else:
#                 total_qty = line_qty_raw # Fallback
#         else:
#             total_qty = 0
#             total_price = 0.0

#         # F. Package Description
#         # e.g., "100,000 SEEDS" based on description
#         if pkg_size_seeds > 0:
#             package_description = f"{pkg_size_seeds:,} SEEDS"
#         else:
#             package_description = find_best_nunhems_package_description(description, pkg_desc_list)

#         # G. Cost Calculation
#         # USD Actual Cost = Total Price / Total KS Qty
#         usd_cost = 0.0
#         if total_qty > 0:
#             usd_cost = total_price / total_qty

#         # H. Link Auxiliary Data
#         q_data = quality_map.get(vendor_lot, {})
#         g_data = germ_map.get(vendor_lot, {})
#         p_data = packing_map.get(vendor_lot, {})

#         # I. Consolidate Item
#         item = {
#             "VendorInvoiceNo": vendor_invoice_no,
#             "PurchaseOrder": po_number,
#             "VendorItemDescription": description,
#             "VendorLotNo": vendor_lot,
#             "VendorBatchNo": None, # Nunhems doesn't usually have a separate batch
#             "OriginCountry": origin_country,
#             "VendorTreatment": treatment,
#             "TreatmentsDescription": "", # User input
#             "TreatmentsDescription2": "", # User input
            
#             # Invoice Financials
#             "TotalQuantity": total_qty, # In KS
#             "TotalPrice": total_price,
#             "USD_Actual_Cost_$": "{:.2f}".format(usd_cost),
#             "PackageDescription": package_description,

#             # Germ Letter Data
#             "Germ": g_data.get("Germ"), # Current Germ
#             "GermDate": g_data.get("GermDate"), # Current Germ Date

#             # Packing List Data
#             "ProductForm": p_data.get("ProductForm"),
#             "SeedSize": p_data.get("SeedSize"),
#             "SeedCount": p_data.get("SeedCount"),

#             # Germ Certificate Data
#             "GrowerGerm": q_data.get("GrowerGerm"), # Certificate Germ
#             "GrowerGermDate": q_data.get("GrowerGermDate"),
#             "Purity": q_data.get("Purity"),
#             "Inert": q_data.get("Inert")
#         }
#         items.append(item)

#     return items

# def extract_nunhems_data_from_bytes(pdf_files: List[Tuple[str, bytes]], pkg_desc_list: list[str]) -> Dict[str, List[Dict]]:
#     """
#     Main extraction function for Nunhems.
#     Orchestrates parsing of Customs Invoices, Germ Letters, Packing Lists, and Certificates.
#     """
#     if not pdf_files: return {}

#     # 1. Parse Auxiliary Files first to build lookup maps
#     quality_map = _extract_nunhems_quality_data(pdf_files)
#     germ_map = _extract_nunhems_germ_data(pdf_files)
#     packing_map = _extract_nunhems_packing_data(pdf_files)

#     grouped_results = {}
    
#     # 2. Process Files to find the Invoice(s)
#     for filename, pdf_bytes in pdf_files:
#         lines, info = _extract_lines_with_info(pdf_bytes)
#         text_content = "\n".join(lines).upper()
        
#         # Identify Customs Invoice
#         # Key indicators: "CUSTOMS INVOICE" or "CONSIGNEE" and contains Pricing info
#         is_customs_invoice = (("CUSTOMS INVOICE" in text_content or "CONSIGNEE" in text_content) 
#                               and "TOTAL PRICE" in text_content or "AMOUNT" in text_content)
        
#         # Fallback for standard invoice if Customs Invoice logic doesn't catch it
#         is_standard_invoice = "INVOICE NUMBER" in text_content and "PACKING LIST" not in text_content

#         po_number = None
#         if m := re.search(r"(?:PO|PURCHASE ORDER)\s*[:#]?\s*(\d{5})", text_content, re.IGNORECASE):
#             po_number = f"PO-{m.group(1)}"

#         log_processing_event(
#             vendor='Nunhems',
#             filename=filename,
#             extraction_info=info,
#             po_number=po_number
#         )

#         items = []
#         if is_customs_invoice:
#             items = _process_customs_invoice(lines, quality_map, germ_map, packing_map, pkg_desc_list)
#         elif is_standard_invoice and not is_customs_invoice:
#             # Fallback to old processor if new Customs Invoice format isn't detected
#             # (Keeping the old logic for backward compatibility with older files)
#             items = _process_single_nunhems_invoice(lines, quality_map, germ_map, packing_map, pkg_desc_list)

#         if items:
#             grouped_results[filename] = items
    
#     return grouped_results

# def find_best_nunhems_package_description(vendor_desc: str, pkg_desc_list: list[str]) -> str:
#     """Finds the best matching package description."""
#     if not vendor_desc or not pkg_desc_list: return ""
    
#     if m := re.search(r"([\d,]+)\s+SDS", vendor_desc, re.IGNORECASE):
#         try:
#             qty_num = int(m.group(1).replace(',', ''))
#             candidate = f"{qty_num:,} SEEDS"
#             if candidate in pkg_desc_list:
#                 return candidate
#         except: pass
        
#     matches = get_close_matches(vendor_desc, pkg_desc_list, n=1, cutoff=0.6)
#     return matches[0] if matches else ""

# # -- Retained Old Invoice Processor for Backward Compatibility --
# def _process_single_nunhems_invoice(lines: List[str], quality_map: dict, germ_map: dict, packing_map: dict, pkg_desc_list: list[str]) -> List[Dict]:
#     """Legacy processor for standard Nunhems invoices."""
#     text_content = "\n".join(lines)
#     vendor_invoice_no = None
#     po_number = None
    
#     if m := re.search(r"Invoice\s+Number[:\s]+([\s\S]*?)\b(\d{9})\b", text_content, re.IGNORECASE):
#         vendor_invoice_no = m.group(2)
#     if m := re.search(r"Customer\s+P\.?O\.?\s+Number[:\s]+([\s\S]*?)\b(\d{5})\b", text_content, re.IGNORECASE):
#         po_number = f"PO-{m.group(2)}"

#     items = []
#     item_header_indices = []
#     for i, line in enumerate(lines):
#         if re.search(r"(\d+[\d,]*)\s+SDS(?!\/LB)", line):
#             item_header_indices.append(i)
    
#     for idx, start_i in enumerate(item_header_indices):
#         end_i = item_header_indices[idx+1] if idx + 1 < len(item_header_indices) else len(lines)
#         block_lines = lines[start_i-2 : end_i] 
#         block_text = "\n".join(block_lines)
        
#         sds_line = lines[start_i]
#         packaging_context_match = re.search(r"([\d,]+)\s+SDS", sds_line)
#         packaging_context_str = f"{packaging_context_match.group(1)} SDS" if packaging_context_match else ""

#         desc_part1 = lines[start_i - 1].strip() if start_i > 0 else ""
#         desc_part2 = lines[start_i + 1].strip() if start_i + 1 < len(lines) else ""
#         vendor_item_description = f"{desc_part1} {desc_part2} {sds_line}".strip()

#         treatment = "Untreated"
#         if "TREATED" in block_text.upper(): treatment = "Treated"

#         unit_price = 0.0
#         price_qty_pattern = re.compile(r"([\d,]+(?:\.\d{2})?)\s+Net price\s+([\d,]+\.\d{2})", re.IGNORECASE)
#         pq_match = price_qty_pattern.search(block_text)
#         if pq_match:
#              unit_price = float(pq_match.group(2).replace(",", ""))
        
#         for l_line in block_lines:
#             lot_match = re.search(r"(\d{11})\s*\|\s*([\d,]+)\s*\|", l_line)
#             if lot_match:
#                 vendor_lot = lot_match.group(1)
#                 lot_qty = int(float(lot_match.group(2).replace(",", "")))
                
#                 origin_country = None
#                 if origin_match := re.search(r"\|\s*([A-Za-z\s]+?)\s+ORIGIN", l_line, re.IGNORECASE):
#                     origin_country = convert_to_alpha2(origin_match.group(1))
                
#                 quality_info = quality_map.get(vendor_lot, {})
#                 germ_info = germ_map.get(vendor_lot, {})
#                 packing_info = packing_map.get(vendor_lot, {})
                
#                 package_description = find_best_nunhems_package_description(packaging_context_str, pkg_desc_list)

#                 calculated_cost = unit_price / lot_qty if lot_qty else 0.0

#                 items.append({
#                     "VendorInvoiceNo": vendor_invoice_no,
#                     "PurchaseOrder": po_number,
#                     "VendorLotNo": vendor_lot, # Mapped to VendorLotNo for consistency
#                     "VendorItemDescription": vendor_item_description,
#                     "OriginCountry": origin_country,
#                     "TotalPrice": round(unit_price, 2),
#                     "TotalQuantity": lot_qty,
#                     "USD_Actual_Cost_$": "{:.5f}".format(calculated_cost),
#                     "VendorTreatment": treatment,
#                     "Purity": quality_info.get("Purity"),
#                     "Inert": quality_info.get("Inert"),
#                     "Germ": germ_info.get("Germ"),
#                     "GermDate": germ_info.get("GermDate"),
#                     "SeedCount": packing_info.get("SeedCount"),
#                     "ProductForm": packing_info.get("ProductForm"),
#                     "SeedSize": packing_info.get("SeedSize"),
#                     "GrowerGerm": quality_info.get("GrowerGerm"),
#                     "GrowerGermDate": quality_info.get("GrowerGermDate"),
#                     "PackageDescription": package_description
#                 })
#     return items


# # vendor_extractors/nunhems.py
# """
# Nunhems / BASF invoice extractor — definitive version with DEBUG logging.

# KEY FIX: Azure Form Recognizer returns per-page results. Previously we were
# flattening all 1030 lines into a single "page", causing _classify_page() to
# see every keyword at once (QUALITY CERTIFICATE, CONSIGNEE, H-S CODE, etc.)
# and always pick quality_cert (first check wins). Now we preserve the page
# structure from OCR so each page gets its own correct classification.
# """

# import os
# import re
# import fitz
# import requests
# import time
# import pycountry
# from datetime import datetime
# from difflib import get_close_matches
# from typing import Dict, List, Optional, Tuple
# from db_logger import log_processing_event

# AZURE_ENDPOINT = os.getenv("AZURE_ENDPOINT")
# AZURE_KEY      = os.getenv("AZURE_KEY")


# # ─────────────────────────────────────────────────────────────────────────────
# # EUROPEAN NUMBER PARSING
# # ─────────────────────────────────────────────────────────────────────────────

# def parse_euro_float(value):
#   """
#   Swaps all commas with dots and all dots with commas in a string representation of a float.
#   Args: value: The input number, as a string or a float/int which will be converted to string.
#   Returns: The string value with swapped separators.
#   """
#   # Convert the input to a string first, in case it's a float/int
#   s = str(value)

#   # Create a translation table:
#   # ord(',') maps comma to dot
#   # ord('.') maps dot to comma
#   # This mapping is done simultaneously
#   translation_table = str.maketrans(',.', '.,')

#   # Apply the translation
#   swapped_s = s.translate(translation_table)

#   return swapped_s

# # def parse_euro_float(s: str) -> float:
# #     """
# #     Robustly parse a European or US formatted number string.
# #     "5.523,00" -> 5523.0 | "344.791" -> 344791.0 | "1.841,0000" -> 1841.0
# #     """
# #     if not s:
# #         return 0.0
# #     clean = s.strip().replace(" ", "")

# #     if "," in clean:
# #         if "." in clean:
# #             last_dot   = clean.rfind(".")
# #             last_comma = clean.rfind(",")
# #             if last_dot < last_comma:
# #                 clean = clean.replace(".", "").replace(",", ".")
# #             else:
# #                 clean = clean.replace(",", "")
# #         else:
# #             if re.search(r",\d{2,}$", clean):
# #                 clean = clean.replace(",", ".")
# #             else:
# #                 clean = clean.replace(",", "")
# #     elif re.match(r"^\d{1,3}(\.\d{3})+$", clean):
# #         # European integer thousands: "344.791" -> "344791"
# #         clean = clean.replace(".", "")

# #     try:
# #         return float(clean)
# #     except ValueError:
# #         return 0.0


# # ─────────────────────────────────────────────────────────────────────────────
# # HELPERS
# # ─────────────────────────────────────────────────────────────────────────────

# def convert_to_alpha2(country_value: str) -> str:
#     if not country_value:
#         return ""
#     country_value = country_value.strip()
#     if len(country_value) == 2:
#         return country_value.upper()
#     try:
#         return pycountry.countries.lookup(country_value).alpha_2
#     except LookupError:
#         return country_value


# def _extract_text_with_azure_ocr(pdf_content: bytes) -> List[List[str]]:
#     """
#     Send PDF to Azure Form Recognizer and return PER-PAGE results.
#     Returns List[List[str]] — one inner list per PDF page.
#     """
#     if not AZURE_ENDPOINT or not AZURE_KEY:
#         raise ValueError("Azure OCR credentials are not set.")
#     headers = {"Ocp-Apim-Subscription-Key": AZURE_KEY, "Content-Type": "application/pdf"}
#     response = requests.post(
#         f"{AZURE_ENDPOINT}formrecognizer/documentModels/prebuilt-layout:analyze?api-version=2023-07-31",
#         headers=headers, data=pdf_content,
#     )
#     if response.status_code != 202:
#         raise RuntimeError(f"OCR request failed: {response.text}")
#     op_url = response.headers["Operation-Location"]
#     for _ in range(30):
#         time.sleep(1.5)
#         result = requests.get(op_url, headers={"Ocp-Apim-Subscription-Key": AZURE_KEY}).json()
#         if result.get("status") == "succeeded":
#             pages_out = []
#             for page in result["analyzeResult"]["pages"]:
#                 page_lines = [
#                     ln.get("content", "").strip()
#                     for ln in page.get("lines", [])
#                     if ln.get("content", "").strip()
#                 ]
#                 pages_out.append(page_lines)
#             return pages_out
#         if result.get("status") == "failed":
#             raise RuntimeError("OCR analysis failed")
#     raise TimeoutError("OCR timed out")


# def _get_pages_with_info(pdf_bytes: bytes, filename: str = "") -> Tuple[List[List[str]], Dict]:
#     info = {"method": "PyMuPDF", "page_count": 0}
#     pages: List[List[str]] = []
#     try:
#         doc = fitz.open(stream=pdf_bytes, filetype="pdf")
#         info["page_count"] = doc.page_count
#         print(f"\nDEBUG [{filename}]: Opened with PyMuPDF. Page count: {doc.page_count}")
#         has_text = False
#         for pg_num, page in enumerate(doc):
#             txt = page.get_text()
#             lines = [l.strip() for l in txt.split("\n") if l.strip()]
#             pages.append(lines)
#             if txt.strip():
#                 has_text = True
#             print(f"  Page {pg_num + 1}: {len(lines)} lines, has_text={bool(txt.strip())}, "
#                   f"first_line={repr(lines[0]) if lines else '(empty)'}")
#         doc.close()
#         if has_text:
#             print(f"DEBUG [{filename}]: PyMuPDF succeeded, returning {len(pages)} pages.")
#             return pages, info
#         else:
#             print(f"DEBUG [{filename}]: PyMuPDF found NO text — falling back to Azure OCR.")
#     except Exception as e:
#         print(f"DEBUG [{filename}]: PyMuPDF exception: {e}")

#     info["method"] = "Azure OCR"
#     print(f"DEBUG [{filename}]: Sending to Azure OCR...")
#     ocr_pages = _extract_text_with_azure_ocr(pdf_bytes)
#     info["page_count"] = len(ocr_pages)
#     total_lines = sum(len(p) for p in ocr_pages)
#     print(f"DEBUG [{filename}]: Azure OCR returned {len(ocr_pages)} pages, {total_lines} total lines.")
#     for pg_num, pg_lines in enumerate(ocr_pages):
#         print(f"  OCR Page {pg_num + 1}: {len(pg_lines)} lines, "
#               f"first_line={repr(pg_lines[0]) if pg_lines else '(empty)'}")
#     return ocr_pages, info


# def _read_label_value(lines: List[str], idx: int, label: str) -> Optional[str]:
#     line = lines[idx]
#     after_colon = re.sub(r"^" + re.escape(label) + r"\s*:\s*", "", line, flags=re.IGNORECASE).strip()
#     if after_colon:
#         return after_colon
#     if idx + 1 < len(lines):
#         nxt = lines[idx + 1].strip()
#         if nxt and not re.match(r"^[A-Za-z /]+:\s*$", nxt):
#             return nxt
#     return None


# # ─────────────────────────────────────────────────────────────────────────────
# # PAGE CLASSIFIER
# # ─────────────────────────────────────────────────────────────────────────────

# def _classify_page(lines: List[str]) -> str:
#     text = " ".join(lines).upper()

#     if "QUALITY CERTIFICATE" in text:
#         return "quality_cert"
#     if "TEST DATE CONFIRMATION" in text:
#         return "germ_letter"
#     if "PACKING LIST" in text and "LOT NUMBER:" in text:
#         return "packing_list"
#     if "CONSIGNEE" in text and "H-S CODE" in text:
#         return "customs_invoice"
#     if "INVOICE" in text and "NET PRICE" in text:
#         return "standard_invoice"
#     return "other"


# def _classify_page_debug(lines: List[str], page_num: int) -> str:
#     text = " ".join(lines).upper()
#     result = _classify_page(lines)
#     checks = {
#         "QUALITY CERTIFICATE": "QUALITY CERTIFICATE" in text,
#         "TEST DATE CONFIRMATION": "TEST DATE CONFIRMATION" in text,
#         "PACKING LIST": "PACKING LIST" in text,
#         "LOT NUMBER:": "LOT NUMBER:" in text,
#         "CONSIGNEE": "CONSIGNEE" in text,
#         "H-S CODE": "H-S CODE" in text,
#         "INVOICE": "INVOICE" in text,
#         "NET PRICE": "NET PRICE" in text,
#     }
#     hits = [k for k, v in checks.items() if v]
#     print(f"  Page {page_num}: classified as '{result}'. Keywords found: {hits}")
#     if result == "other":
#         print(f"    -> First 3 lines: {lines[:3]}")
#     return result


# # ─────────────────────────────────────────────────────────────────────────────
# # QUALITY CERTIFICATE PARSER
# # ─────────────────────────────────────────────────────────────────────────────

# def _parse_quality_cert_page(lines: List[str]) -> Dict[str, Dict]:
#     lot_no: Optional[str] = None
#     for i, line in enumerate(lines):
#         if re.search(r"Lot\s*/?\s*batch\s+number", line, re.IGNORECASE):
#             for offset in range(0, 4):
#                 if i + offset < len(lines):
#                     m = re.search(r"\b(\d{11})\b", lines[i + offset])
#                     if m:
#                         lot_no = m.group(1)
#                         break
#         if lot_no:
#             break
#     if not lot_no:
#         return {}

#     data: Dict = {}

#     for i, line in enumerate(lines):
#         if "Normal seedlings" in line:
#             for j in range(i + 1, min(i + 5, len(lines))):
#                 if m := re.search(r"(\d+)\s*%", lines[j]):
#                     data["GrowerGerm"] = int(m.group(1))
#                     break
#             break

#     for i, line in enumerate(lines):
#         if re.match(r"^Pure\s+seeds?\s*$", line, re.IGNORECASE):
#             for j in range(i + 1, min(i + 5, len(lines))):
#                 floats = re.findall(r"(\d+[,.]?\d*)\s*%", lines[j])
#                 if not floats:
#                     floats = re.findall(r"(\d+[,.]?\d+)", lines[j])
#                 if floats:
#                     try:
#                         pure  = parse_euro_float(floats[0])
#                         inert = parse_euro_float(floats[1]) if len(floats) > 1 else 0.0
#                         if pure == 100.0:
#                             pure = 99.99
#                             inert = 0.01
#                         data["Purity"] = pure
#                         data["Inert"]  = inert
#                     except (ValueError, IndexError):
#                         pass
#                     break
#             break

#     for line in lines:
#         if m := re.search(r"([\d.,]+)\s*seeds?/kg", line, re.IGNORECASE):
#             sc = int(parse_euro_float(m.group(1)).replace(",", ""))
#             if sc > 0:
#                 data["SeedCount"] = sc
#             break

#     # Look for Date mapping properly (handling Azure OCR line splits)
#     for i, line in enumerate(lines):
#         if re.match(r"^Date\s*:", line, re.IGNORECASE):
#             val = _read_label_value(lines, i, "Date")
#             if val:
#                 if m := re.search(r"([A-Za-z]+\s+\d{1,2},\s*\d{4})", val):
#                     try:
#                         dt = datetime.strptime(m.group(1), "%B %d, %Y")
#                         data["GrowerGermDate"] = dt.strftime("%m/%d/%Y")
#                     except ValueError:
#                         pass
#             break

#     return {lot_no: data}


# # ─────────────────────────────────────────────────────────────────────────────
# # GERM LETTER PARSER
# # ─────────────────────────────────────────────────────────────────────────────

# def _parse_germ_letter_page(lines: List[str]) -> Dict[str, Dict]:
#     result: Dict[str, Dict] = {}
#     for i, line in enumerate(lines):
#         if m := re.search(r"\b(\d{11})\b", line):
#             lot     = m.group(1)
#             context = " ".join(lines[i : i + 5])
#             germ = germ_date = None
#             if g := re.search(r"(\d+)\s*%", context):
#                 germ = int(g.group(1))
#             if d := re.search(r"\b(\d{1,2})/(\d{4})\b", context):
#                 month, year = d.groups()
#                 germ_date = f"{int(month):02d}/01/{year}"
#             if germ or germ_date:
#                 result[lot] = {"Germ": germ, "GermDate": germ_date}
#     return result


# # ─────────────────────────────────────────────────────────────────────────────
# # PACKING LIST PARSER
# # ─────────────────────────────────────────────────────────────────────────────

# def _parse_packing_list_page(lines: List[str]) -> Dict[str, Dict]:
#     result: Dict[str, Dict] = {}

#     for i, line in enumerate(lines):
#         if not re.search(r"(?i)\bLot\s+Number:", line):
#             continue

#         combined = line
#         if i + 1 < len(lines):
#             combined += " " + lines[i + 1]

#         lot_m = re.search(r"\b(\d{11})\b", combined)
#         if not lot_m:
#             continue
#         lot_no = lot_m.group(1)
#         data   = result.setdefault(lot_no, {})

#         sc_m = re.search(r"S/C\s*:\s*([\d.,]+)", combined)
#         if sc_m and "SeedCount" not in data:
#             sc = int(parse_euro_float(sc_m.group(1)).replace(",", ""))
#             if sc > 0:
#                 data["SeedCount"] = sc

#         window_start = max(0, i - 20)
#         window = lines[window_start : i]

#         for j, w_line in enumerate(window):
#             if re.match(r"^Seed\s+Form\s*:\s*$", w_line, re.IGNORECASE):
#                 if j + 1 < len(window):
#                     val = window[j + 1].strip()
#                     if val and not re.match(r"^(Seed\s+(Size|Form|Count)|Treated|Order|Customer)", val, re.IGNORECASE):
#                         data.setdefault("SeedForm", val)
#             elif re.match(r"^Seed\s+Form:\s+\S+", w_line, re.IGNORECASE):
#                 val = re.sub(r"^Seed\s+Form:\s*", "", w_line, flags=re.IGNORECASE).strip()
#                 if val:
#                     data.setdefault("SeedForm", val)

#             if re.match(r"^Seed\s+Size\s*:\s*$", w_line, re.IGNORECASE):
#                 if j + 1 < len(window):
#                     val = window[j + 1].strip()
#                     if val and not re.match(r"^(Seed|Treated)", val, re.IGNORECASE):
#                         data.setdefault("SeedSize", val.replace(",", "."))
#             elif re.match(r"^Seed\s+Size:\s+\S+", w_line, re.IGNORECASE):
#                 val = re.sub(r"^Seed\s+Size:\s*", "", w_line, flags=re.IGNORECASE).strip()
#                 if val:
#                     data.setdefault("SeedSize", val.replace(",", "."))

#     return result


# # ─────────────────────────────────────────────────────────────────────────────
# # STANDARD INVOICE HEADER PARSER
# # ─────────────────────────────────────────────────────────────────────────────

# def _parse_standard_invoice_header(lines: List[str]) -> Tuple[Optional[str], Optional[str]]:
#     invoice_no: Optional[str] = None
#     po_no:      Optional[str] = None
#     text = "\n".join(lines)

#     if m := re.search(r"Invoice\s+Number[:\s]+(\d{9})", text, re.IGNORECASE):
#         invoice_no = m.group(1)

#     for i, line in enumerate(lines):
#         if re.search(r"Customer\s+P\.?O\.?\s+Number", line, re.IGNORECASE):
#             search = " ".join(lines[i : i + 6])
#             if m := re.search(r"\b(\d{5})\b", search):
#                 po_no = f"PO-{m.group(1)}"
#             break

#     if not po_no:
#         for i, line in enumerate(lines):
#             if re.search(r"(Cus\.?\s*P\.?O\.?|P\.O\.\s*Number|Purchase Order)", line, re.IGNORECASE):
#                 search = " ".join(lines[i : i + 4])
#                 if m := re.search(r"\b(\d{5})\b", search):
#                     po_no = f"PO-{m.group(1)}"
#                     break

#     if not po_no:
#         for line in lines[:50]:
#             line_stripped = line.strip()
#             if re.match(r"^\d{5}$", line_stripped):
#                 po_no = f"PO-{line_stripped}"
#                 break

#     return invoice_no, po_no


# # ─────────────────────────────────────────────────────────────────────────────
# # CUSTOMS INVOICE PARSER
# # ─────────────────────────────────────────────────────────────────────────────

# def _extract_po_from_customs_lines(lines: List[str]) -> Optional[str]:
#     for i, line in enumerate(lines):
#         if re.search(r"Cus\.?\s*P\.?O\.?", line, re.IGNORECASE):
#             search = " ".join(lines[i : i + 4])
#             if m := re.search(r"\b(\d{5})\b", search):
#                 return f"PO-{m.group(1)}"
#     return None


# def _parse_customs_invoice_pages(
#     lines:         List[str],
#     quality_map:   Dict[str, Dict],
#     germ_map:      Dict[str, Dict],
#     packing_map:   Dict[str, Dict],
#     pkg_desc_list: List[str],
# ) -> Tuple[List[Dict], Optional[str]]:
#     po_number = _extract_po_from_customs_lines(lines)
#     print(f"\nDEBUG [customs_invoice_parser]: Total lines to parse: {len(lines)}")
#     print(f"DEBUG [customs_invoice_parser]: PO found: {po_number}")

#     hs_hits = [i for i, ln in enumerate(lines) if re.match(r"^H-S\s*Code\s*:", ln, re.IGNORECASE)]
#     print(f"DEBUG [customs_invoice_parser]: H-S Code hits ({len(hs_hits)} found):")

#     items: List[Dict] = []
#     n = len(lines)

#     for idx, i in enumerate(hs_hits):
#         print(f"\nDEBUG [customs_invoice_parser]: --- H-S block at line {i} ---")
        
#         # Isolate the block lines until the next H-S Code
#         end_i = hs_hits[idx+1] if idx + 1 < len(hs_hits) else min(i + 50, n)
#         block_lines = lines[i:end_i]

#         variety        = ""
#         pkg_size_str   = ""
#         pkg_size_seeds = 0
#         treatment      = "Untreated"
#         lot_no: Optional[str] = None
#         lot_ea         = 0
#         origin         = ""
#         amount         = 0.0

#         for j, bl in enumerate(block_lines):
#             bl_strip = bl.strip()
            
#             # --- Kind / Variety ---
#             if re.match(r"^Kind/variety\s*:", bl_strip, re.IGNORECASE):
#                 val = _read_label_value(block_lines, j, "Kind/variety")
#                 if val: variety = val.strip()

#             # --- Package Size (with lock to prevent overwriting) ---
#             if re.match(r"^Package\s+Size\s*:", bl_strip, re.IGNORECASE):
#                 val = _read_label_value(block_lines, j, "Package Size")
#                 if val:
#                     pkg_size_str = val.strip()
#             elif not pkg_size_str and ("SDS" in bl_strip.upper() or "SEEDS" in bl_strip.upper()):
#                 # Only lock in if it has numbers (a real size) and isn't a company name
#                 if re.search(r"\d", bl_strip) and not re.match(r"^(Kind/variety|Lot Number|H-S Code)", bl_strip, re.IGNORECASE):
#                     pkg_size_str = bl_strip

#             # --- Treated With ---
#             if re.match(r"^Treated\s+With\s*:", bl_strip, re.IGNORECASE):
#                 val = _read_label_value(block_lines, j, "Treated With")
#                 if val:
#                     t_val = val.strip().capitalize()
#                     if t_val.upper() == "UNTREATED": treatment = "Untreated"
#                     elif t_val.upper() == "TREATED": treatment = "Treated"

#             # --- Lot Number ---
#             if re.match(r"^Lot\s+Number\s*:", bl_strip, re.IGNORECASE):
#                 val = _read_label_value(block_lines, j, "Lot Number")
#                 if val:
#                     if lot_m := re.search(r"\b(\d{11})\b", val):
#                         lot_no = lot_m.group(1)
#                     if ea_m := re.search(r"\b(\d+)\s*EA\b", val, re.IGNORECASE):
#                         lot_ea = int(ea_m.group(1))

#             # --- Origin ---
#             if re.match(r"^[A-Z][A-Za-z ]+\s+Origin\*?\s*$", bl_strip):
#                 country = re.sub(r"\s*Origin\*?\s*$", "", bl_strip, flags=re.IGNORECASE).strip()
#                 origin = convert_to_alpha2(country)

#         # Secondary pass for Quantity (EA) and Amount (Price)
#         for bl in block_lines:
#             bl_strip = bl.strip()
            
#             # If Lot line missed the EA quantity, check elsewhere in block
#             if not lot_ea:
#                 if ea_m := re.search(r"\b(\d+)\s*EA\b", bl_strip, re.IGNORECASE):
#                     lot_ea = int(ea_m.group(1))

#             # Find Amount: Highest European number with exactly 2 decimal places
#             # Ignore 8-digit H-S codes or 11-digit lot numbers
#             if lot_no and not re.match(r"^\d{8}$", bl_strip) and not re.search(r"\b\d{11}\b", bl_strip):
#                 amt_m = re.search(r"([\d.]+,\d{2})\s*$", bl_strip)
#                 if amt_m:
#                     candidate = parse_euro_float(amt_m.group(1))
#                     # Avoid grabbing unit price by selecting the largest
#                     if candidate > amount and candidate < 1000000 and candidate != float(lot_ea):
#                         amount = candidate

#         # --- Data Formulation ---
#         if pkg_size_str:
#             if ps_m := re.search(r"(?:of\s+)?([\d.,]+)\s*SDS", pkg_size_str, re.IGNORECASE):
#                 pkg_size_seeds = int(parse_euro_float(ps_m.group(1)))

#         if lot_no and (variety or pkg_size_str):
#             # Perfect description formatting with comma
#             if pkg_size_seeds > 0:
#                 description = f"{variety.upper()} {pkg_size_seeds:,} SDS".strip()
#             else:
#                 description = f"{variety.upper()} {pkg_size_str}".strip() or f"Item for Lot {lot_no}"

#             if pkg_size_seeds > 0 and lot_ea > 0:
#                 total_qty = (lot_ea * pkg_size_seeds) / 1000.0
#             else:
#                 total_qty = float(lot_ea)

#             usd_cost = round(amount / total_qty, 4) if total_qty > 0 else 0.0
#             pkg_desc_str = f"{pkg_size_seeds:,} SEEDS" if pkg_size_seeds > 0 else \
#                            find_best_nunhems_package_description(description, pkg_desc_list)

#             q_data = quality_map.get(lot_no, {})
#             g_data = germ_map.get(lot_no, {})
#             p_data = packing_map.get(lot_no, {})

#             # Format seed size to have decimal dot instead of comma
#             seed_size = p_data.get("SeedSize")
#             if seed_size:
#                 seed_size = seed_size.replace(",", ".")

#             print(f"  -> ITEM CREATED: {description}, qty={total_qty}, price={amount}, cost={usd_cost}")

#             items.append({
#                 "VendorInvoiceNo":        None,
#                 "PurchaseOrder":          po_number,
#                 "VendorItemDescription":  description,
#                 "VendorLotNo":            lot_no,
#                 "OriginCountry":          origin,
#                 "VendorTreatment":        treatment,
#                 "TreatmentsDescription":  "",
#                 "TreatmentsDescription2": "",
#                 "TotalQuantity":          total_qty,
#                 "TotalPrice":             amount,
#                 "USD_Actual_Cost_$":      f"{usd_cost:.2f}",
#                 "PackageDescription":     pkg_desc_str,
#                 "Germ":                   g_data.get("Germ"),
#                 "GermDate":               g_data.get("GermDate"),
#                 "SeedCount":              p_data.get("SeedCount"),
#                 "SeedForm":               p_data.get("SeedForm"),
#                 "SeedSize":               seed_size,
#                 "GrowerGerm":             q_data.get("GrowerGerm"),
#                 "GrowerGermDate":         q_data.get("GrowerGermDate"),
#                 "Purity":                 q_data.get("Purity"),
#                 "Inert":                  q_data.get("Inert"),
#             })

#     print(f"\nDEBUG [customs_invoice_parser]: Extracted {len(items)} items total.")
#     return items, po_number


# # ─────────────────────────────────────────────────────────────────────────────
# # PUBLIC INTERFACE
# # ─────────────────────────────────────────────────────────────────────────────

# def extract_nunhems_data_from_bytes(
#     pdf_files:     List[Tuple[str, bytes]],
#     pkg_desc_list: List[str],
# ) -> Dict[str, List[Dict]]:
#     if not pdf_files:
#         return {}

#     print(f"\n{'='*60}")
#     print(f"DEBUG: extract_nunhems_data_from_bytes called with {len(pdf_files)} file(s):")

#     # ── Step 1: Build auxiliary lookup maps ──────────────────────────────────
#     print(f"\nDEBUG: === Step 1: Building auxiliary maps ===")
#     quality_map: Dict[str, Dict] = {}
#     germ_map:    Dict[str, Dict] = {}
#     packing_map: Dict[str, Dict] = {}

#     for filename, pdf_bytes in pdf_files:
#         pages, _ = _get_pages_with_info(pdf_bytes, filename)
#         for pg_num, page_lines in enumerate(pages, 1):
#             ptype = _classify_page_debug(page_lines, pg_num)
#             if ptype == "quality_cert":
#                 result = _parse_quality_cert_page(page_lines)
#                 quality_map.update(result)
#             elif ptype == "germ_letter":
#                 result = _parse_germ_letter_page(page_lines)
#                 germ_map.update(result)
#             elif ptype == "packing_list":
#                 result = _parse_packing_list_page(page_lines)
#                 for lot, lot_data in result.items():
#                     existing = packing_map.setdefault(lot, {})
#                     for k, v in lot_data.items():
#                         if v and k not in existing:
#                             existing[k] = v

#     # ── Step 2: Find vendor invoice number ───────────────────────────────────
#     print(f"\nDEBUG: === Step 2: Searching for standard invoice ===")
#     global_invoice_no: Optional[str] = None
#     global_po_no:      Optional[str] = None

#     for filename, pdf_bytes in pdf_files:
#         pages, _ = _get_pages_with_info(pdf_bytes, filename)
#         page_types = [_classify_page(p) for p in pages]
#         if "standard_invoice" in page_types:
#             flat = [l for p in pages for l in p]
#             inv_no, po_no = _parse_standard_invoice_header(flat)
#             global_invoice_no = inv_no
#             global_po_no      = po_no
#             print(f"  -> Found standard invoice: inv_no={inv_no}, po_no={po_no}")
#             break

#     # ── Step 3: Extract items from customs invoice pages ─────────────────────
#     print(f"\nDEBUG: === Step 3: Extracting from customs invoice pages ===")
#     grouped_results: Dict[str, List[Dict]] = {}

#     for filename, pdf_bytes in pdf_files:
#         pages, info = _get_pages_with_info(pdf_bytes, filename)

#         customs_lines: List[str] = []
#         for pg_num, page_lines in enumerate(pages, 1):
#             ptype = _classify_page(page_lines)
#             if ptype == "customs_invoice":
#                 customs_lines.extend(page_lines)

#         if not customs_lines:
#             log_processing_event(vendor="Nunhems", filename=filename, extraction_info=info, po_number=global_po_no)
#             continue

#         items, po_number = _parse_customs_invoice_pages(
#             customs_lines, quality_map, germ_map, packing_map, pkg_desc_list
#         )

#         effective_po = po_number or global_po_no
#         for item in items:
#             if global_invoice_no and not item.get("VendorInvoiceNo"):
#                 item["VendorInvoiceNo"] = global_invoice_no
#             if effective_po and not item.get("PurchaseOrder"):
#                 item["PurchaseOrder"] = effective_po

#         log_processing_event(vendor="Nunhems", filename=filename, extraction_info=info, po_number=effective_po)

#         if items:
#             grouped_results[filename] = items

#     print(f"\nDEBUG: === Final result: {len(grouped_results)} file(s) with data ===")
#     print(f"{'='*60}\n")
#     return grouped_results


# def find_best_nunhems_package_description(vendor_desc: str, pkg_desc_list: List[str]) -> str:
#     if not vendor_desc or not pkg_desc_list:
#         return ""
#     if m := re.search(r"([\d,]+)\s+SDS", vendor_desc, re.IGNORECASE):
#         try:
#             qty_num   = int(m.group(1).replace(",", "").replace(".", ""))
#             candidate = f"{qty_num:,} SEEDS"
#             if candidate in pkg_desc_list:
#                 return candidate
#         except ValueError:
#             pass
#     matches = get_close_matches(vendor_desc, pkg_desc_list, n=1, cutoff=0.6)
#     return matches[0] if matches else ""


# # ─────────────────────────────────────────────────────────────────────────────
# # LEGACY FALLBACK
# # ─────────────────────────────────────────────────────────────────────────────

# def _process_single_nunhems_invoice(
#     lines:         List[str],
#     quality_map:   dict,
#     germ_map:      dict,
#     packing_map:   dict,
#     pkg_desc_list: List[str],
# ) -> List[Dict]:
#     text_content      = "\n".join(lines)
#     vendor_invoice_no = None
#     po_number         = None

#     if m := re.search(r"Invoice\s+Number[:\s]+([\s\S]*?)\b(\d{9})\b", text_content, re.IGNORECASE):
#         vendor_invoice_no = m.group(2)
#     if m := re.search(r"Customer\s+P\.?O\.?\s+Number[:\s]+([\s\S]*?)\b(\d{5})\b", text_content, re.IGNORECASE):
#         po_number = f"PO-{m.group(2)}"

#     items = []
#     item_header_indices = [
#         i for i, line in enumerate(lines)
#         if re.search(r"(\d+[\d,]*)\s+SDS(?!\/LB)", line)
#     ]

#     for idx, start_i in enumerate(item_header_indices):
#         end_i       = item_header_indices[idx + 1] if idx + 1 < len(item_header_indices) else len(lines)
#         block_lines = lines[start_i - 2 : end_i]
#         block_text  = "\n".join(block_lines)
#         sds_line    = lines[start_i]

#         packaging_context_match = re.search(r"([\d,]+)\s+SDS", sds_line)
#         packaging_context_str   = f"{packaging_context_match.group(1)} SDS" if packaging_context_match else ""
#         desc_part1 = lines[start_i - 1].strip() if start_i > 0 else ""
#         desc_part2 = lines[start_i + 1].strip() if start_i + 1 < len(lines) else ""
#         vendor_item_description = f"{desc_part1} {desc_part2} {sds_line}".strip()

#         treatment = "Untreated"
#         if "TREATED" in block_text.upper():
#             treatment = "Treated"

#         unit_price = 0.0
#         pq_match   = re.compile(
#             r"([\d,]+(?:\.\d{2})?)\s+Net price\s+([\d,]+\.\d{2})", re.IGNORECASE
#         ).search(block_text)
#         if pq_match:
#             unit_price = float(pq_match.group(2).replace(",", ""))

#         for l_line in block_lines:
#             lot_match = re.search(r"(\d{11})\s*\|\s*([\d,]+)\s*\|", l_line)
#             if not lot_match:
#                 continue
#             vendor_lot = lot_match.group(1)
#             lot_qty    = int(float(lot_match.group(2).replace(",", "")))
#             origin_country = None
#             if origin_match := re.search(r"\|\s*([A-Za-z\s]+?)\s+ORIGIN", l_line, re.IGNORECASE):
#                 origin_country = convert_to_alpha2(origin_match.group(1))
#             quality_info = quality_map.get(vendor_lot, {})
#             germ_info    = germ_map.get(vendor_lot, {})
#             packing_info = packing_map.get(vendor_lot, {})
#             package_desc = find_best_nunhems_package_description(packaging_context_str, pkg_desc_list)
#             calculated_cost = unit_price / lot_qty if lot_qty else 0.0
#             seed_size = packing_info.get("SeedSize")
#             if seed_size:
#                 seed_size = seed_size.replace(",", ".")
#             items.append({
#                 "VendorInvoiceNo":        vendor_invoice_no,
#                 "PurchaseOrder":          po_number,
#                 "VendorLotNo":            vendor_lot,
#                 "VendorItemDescription":  vendor_item_description,
#                 "OriginCountry":          origin_country,
#                 "TotalPrice":             round(unit_price, 2),
#                 "TotalQuantity":          lot_qty,
#                 "USD_Actual_Cost_$":      f"{calculated_cost:.5f}",
#                 "VendorTreatment":        treatment,
#                 "Purity":                 quality_info.get("Purity"),
#                 "Inert":                  quality_info.get("Inert"),
#                 "Germ":                   germ_info.get("Germ"),
#                 "GermDate":               germ_info.get("GermDate"),
#                 "SeedCount":              packing_info.get("SeedCount"),
#                 "SeedForm":               packing_info.get("SeedForm"),
#                 "SeedSize":               seed_size,
#                 "GrowerGerm":             quality_info.get("GrowerGerm"),
#                 "GrowerGermDate":         quality_info.get("GrowerGermDate"),
#                 "PackageDescription":     package_desc,
#             })
#     return items


# vendor_extractors/nunhems.py
"""
Nunhems / BASF invoice extractor — definitive version with DEBUG logging.

KEY FIX: Azure Form Recognizer returns per-page results. Previously we were
flattening all 1030 lines into a single "page", causing _classify_page() to
see every keyword at once (QUALITY CERTIFICATE, CONSIGNEE, H-S CODE, etc.)
and always pick quality_cert (first check wins). Now we preserve the page
structure from OCR so each page gets its own correct classification.
"""

import os
import re
import fitz
import requests
import time
import pycountry
from collections import defaultdict
from datetime import datetime
from decimal import Decimal, ROUND_HALF_UP
from difflib import get_close_matches
from typing import Dict, List, Optional, Tuple
from db_logger import log_processing_event


# ─────────────────────────────────────────────────────────────────────────────
# EUROPEAN NUMBER PARSING
# ─────────────────────────────────────────────────────────────────────────────

def parse_euro_float(value):
    """
    Swaps all commas with dots and all dots with commas in a string representation of a float.

    Args:
      value: The input number, as a string or a float/int which will be converted to string.

    Returns:
      The string with swapped separators.
    """
    # Convert the input to a string first, in case it's a float/int
    s = str(value).strip()

    # Create a translation table:
    # ord(',') maps comma to dot
    # ord('.') maps dot to comma
    # This mapping is done simultaneously
    translation_table = str.maketrans(',.', '.,')

    # Apply the translation
    swapped_s = s.translate(translation_table)

    return swapped_s

def to_float(val_str: str) -> float:
    """Helper to safely cast the user's parse_euro_float string output into a Python float."""
    if not val_str: 
        return 0.0
    swapped = parse_euro_float(val_str)
    try:
        # Remove the thousands comma so Python can cast to float
        return float(swapped.replace(',', ''))
    except ValueError:
        return 0.0


# ─────────────────────────────────────────────────────────────────────────────
# HELPERS
# ─────────────────────────────────────────────────────────────────────────────

def convert_to_alpha2(country_value: str) -> str:
    if not country_value:
        return ""
    country_value = country_value.strip()
    if len(country_value) == 2:
        return country_value.upper()
    try:
        return pycountry.countries.lookup(country_value).alpha_2
    except LookupError:
        return country_value


def _extract_text_with_azure_ocr(pdf_content: bytes) -> List[List[str]]:
    """
    Send PDF to Azure Form Recognizer and return PER-PAGE results.
    Returns List[List[str]] — one inner list per PDF page.
    """
    endpoint = os.getenv("AZURE_ENDPOINT", "").rstrip("/")
    key = os.getenv("AZURE_KEY")
    if not endpoint or not key:
        raise ValueError("Azure OCR credentials are not set.")
    headers = {"Ocp-Apim-Subscription-Key": key, "Content-Type": "application/pdf"}
    response = requests.post(
        f"{endpoint}/formrecognizer/documentModels/prebuilt-layout:analyze?api-version=2023-07-31",
        headers=headers, data=pdf_content, timeout=30,
    )
    response.raise_for_status()
    if response.status_code != 202:
        raise RuntimeError("Azure did not accept Nunhems OCR")
    op_url = response.headers["Operation-Location"]
    for _ in range(30):
        time.sleep(1.5)
        result_response = requests.get(op_url, headers={"Ocp-Apim-Subscription-Key": key}, timeout=15)
        result_response.raise_for_status()
        result = result_response.json()
        if result.get("status") == "succeeded":
            pages_out = []
            for page in result["analyzeResult"]["pages"]:
                page_lines = [
                    ln.get("content", "").strip()
                    for ln in page.get("lines", [])
                    if ln.get("content", "").strip()
                ]
                pages_out.append(page_lines)
            return pages_out
        if result.get("status") == "failed":
            raise RuntimeError("OCR analysis failed")
    raise TimeoutError("OCR timed out")


def _get_pages_with_info(pdf_bytes: bytes, filename: str = "") -> Tuple[List[List[str]], Dict]:
    info = {"method": "PyMuPDF", "page_count": 0}
    pages: List[List[str]] = []
    scanned_pages = []
    try:
        with fitz.open(stream=pdf_bytes, filetype="pdf") as doc:
            info["page_count"] = doc.page_count
            for index, page in enumerate(doc):
                lines = [line.strip() for line in page.get_text().splitlines() if line.strip()]
                pages.append(lines)
                # An approval stamp can be searchable even when the underlying certificate is a scan.
                if any(
                    (fitz.Rect(image["bbox"]) & page.rect).get_area() > page.rect.get_area() / 2
                    for image in page.get_image_info()
                ) and _needs_page_ocr(lines):
                    scanned_pages.append(index)
    except (RuntimeError, ValueError) as exc:
        print(f"DEBUG [{filename}]: PyMuPDF exception: {exc}")

    if any(pages) and not scanned_pages:
        return pages, info

    try:
        ocr_pages = _read_ocr_pages(pdf_bytes, filename)
    except NunhemsInvoiceError as exc:
        if not any(pages):
            raise
        info["ocr_error"] = str(exc)
        return pages, info
    info["method"] = "Azure OCR"
    if not any(pages):
        info["page_count"] = len(ocr_pages)
        return ocr_pages, info

    if len(ocr_pages) != len(pages):
        info["ocr_error"] = f"OCR could not read every page of {filename}. Check that the PDF is legible."
        return pages, info
    for index in scanned_pages:
        if ocr_pages[index]:
            pages[index] = ocr_pages[index]
        else:
            info["ocr_error"] = f"OCR could not read page {index + 1} of {filename}."
    info["ocr_pages"] = ocr_pages
    return pages, info


def _read_ocr_pages(pdf_bytes, filename):
    try:
        ocr_pages = _extract_text_with_azure_ocr(pdf_bytes)
        if not any(ocr_pages):
            raise RuntimeError("OCR returned no readable text")
    except (requests.RequestException, ValueError, RuntimeError, TimeoutError, KeyError) as exc:
        raise NunhemsInvoiceError(
            f"OCR could not read {filename}. Check that the PDF is legible and try again."
        ) from exc
    return ocr_pages


def _needs_page_ocr(lines):
    page_type = _classify_page(lines)
    if page_type == "quality_cert":
        return not (
            (_parse_sap_certificate_ref(lines) or _parse_quality_cert_page(lines))
            and _parse_quality_fields(lines)
        )
    if page_type == "germ_letter":
        return not (_parse_sap_germ_letters(lines) or _parse_germ_letter_page(lines))
    text = _sap_text(lines)
    return page_type == "other" and not (_SAP_INVOICE.search(text) or _SAP_PICKING.search(text))


def _read_label_value(lines: List[str], idx: int, label: str) -> Optional[str]:
    line = lines[idx]
    after_colon = re.sub(r"^" + re.escape(label) + r"\s*:\s*", "", line, flags=re.IGNORECASE).strip()
    if after_colon:
        return after_colon
    if idx + 1 < len(lines):
        nxt = lines[idx + 1].strip()
        if nxt and not re.match(r"^[A-Za-z /]+:\s*$", nxt):
            return nxt
    return None


# ─────────────────────────────────────────────────────────────────────────────
# PAGE CLASSIFIER
# ─────────────────────────────────────────────────────────────────────────────

def _classify_page(lines: List[str]) -> str:
    text = " ".join(" ".join(lines).upper().split())

    if "QUALITY CERTIFICATE" in text:
        return "quality_cert"
    if "TEST DATE CONFIRMATION" in text:
        return "germ_letter"
    if "PACKING LIST" in text and "LOT NUMBER:" in text:
        return "packing_list"
    if "CONSIGNEE" in text and "H-S CODE" in text:
        return "customs_invoice"
    if "INVOICE" in text and "NET PRICE" in text:
        return "standard_invoice"
    return "other"


def _classify_page_debug(lines: List[str], page_num: int) -> str:
    text = " ".join(lines).upper()
    result = _classify_page(lines)
    checks = {
        "QUALITY CERTIFICATE": "QUALITY CERTIFICATE" in text,
        "TEST DATE CONFIRMATION": "TEST DATE CONFIRMATION" in text,
        "PACKING LIST": "PACKING LIST" in text,
        "LOT NUMBER:": "LOT NUMBER:" in text,
        "CONSIGNEE": "CONSIGNEE" in text,
        "H-S CODE": "H-S CODE" in text,
        "INVOICE": "INVOICE" in text,
        "NET PRICE": "NET PRICE" in text,
    }
    hits = [k for k, v in checks.items() if v]
    print(f"  Page {page_num}: classified as '{result}'. Keywords found: {hits}")
    if result == "other":
        print(f"    -> First 3 lines: {lines[:3]}")
    return result


# ─────────────────────────────────────────────────────────────────────────────
# QUALITY CERTIFICATE PARSER
# ─────────────────────────────────────────────────────────────────────────────

def _parse_sap_certificate_ref(lines: List[str]) -> Optional[Tuple[str, str]]:
    refs = set(re.findall(
        r"^Lot\s*/?\s*Batch\s+number\b\s*:?\s*([A-Z0-9]{10})\s*/\s*(\d{6,11})\b",
        "\n".join(lines).upper(), re.M | re.I,
    ))
    return next(iter(refs)) if len(refs) == 1 else None


def _parse_quality_cert_page(lines: List[str]) -> Dict[str, Dict]:
    if ref := _parse_sap_certificate_ref(lines):
        lot = ref[1]
        return {lot: _parse_quality_fields(lines)} if len(lot) == 11 else {}

    lot_no: Optional[str] = None
    for i, line in enumerate(lines):
        if re.search(r"Lot\s*/?\s*batch\s+number", line, re.IGNORECASE):
            for offset in range(0, 4):
                if i + offset < len(lines):
                    m = re.search(r"\b(\d{11})\b", lines[i + offset])
                    if m:
                        lot_no = m.group(1)
                        break
        if lot_no:
            break
    if not lot_no:
        return {}

    return {lot_no: _parse_quality_fields(lines)}


def _parse_quality_fields(lines: List[str]) -> Dict:
    data: Dict = {}
    text = "\n".join(lines)
    for label, fields in ((r"Normal\s+seedlings", ("GrowerGerm",)), (r"Pure\s+seeds?", ("Purity", "Inert"))):
        match = re.search(rf"\b{label}\b", text, re.IGNORECASE)
        if not match:
            continue
        following = "\n".join(text[match.end():].splitlines()[:7])
        table = re.split(r"\b(?:Remarks|Kind\s+of\s+inert\s+matter|Germination|Physical\s+Purity|Seed\s+Count)\b",
                         following, maxsplit=1, flags=re.IGNORECASE)[0]
        values = re.findall(r"(?<![\d.,])(\d{1,3}(?:[.,]\d+)?)\s*%", table)
        if not values and fields[0] == "Purity":
            values = re.findall(r"(?<![\d.,])(\d{1,3}[.,]\d+)", table)
        for field, value in zip(fields, values):
            number = float(value.replace(",", "."))
            if 0 <= number <= 100:
                data[field] = int(number) if number.is_integer() else number
    if data.get("Purity") == 100:
        data.update(Purity=99.99, Inert=0.01)
    elif "Purity" in data:
        data.setdefault("Inert", 0.0)

    if "GrowerGerm" not in data and (table := re.search(
        r"^Germination\b(.*?)(?=^Remarks\b|^Physical\s+Purity\b|\Z)", text, re.I | re.M | re.S
    )):
        values = [int(value) for value in re.findall(r"(?<![\d.,])(\d{1,3})\s*%", table[1])]
        if len(values) == 3 and sum(values) == 100:
            data["GrowerGerm"] = values[0]

    if count := re.search(r"(?<![\d.,])(\d{1,3}(?:[., \u00a0]\d{3})+|\d+)\s*seeds?\s*/\s*kg\b", text, re.I):
        seed_count = int(re.sub(r"\D", "", count[1]))
        if seed_count > 0:
            data["SeedCount"] = seed_count

    if match := re.search(r"\bDate\s*:\s*(\w+)\s+(\d{1,2}),\s*(\d{4})", text, re.IGNORECASE):
        month, day, year = match.groups()
        for month_format in ("%B", "%b"):
            try:
                date = datetime.strptime(f"{month} {day} {year}", f"{month_format} %d %Y")
            except ValueError:
                continue
            data["GrowerGermDate"] = date.strftime("%m/%d/%Y")
            break
    return data


# ─────────────────────────────────────────────────────────────────────────────
# GERM LETTER PARSER
# ─────────────────────────────────────────────────────────────────────────────

_GERM_LOT_ID = re.compile(r"\b(?:([A-Z0-9]{10})\s*/\s*(\d{7,11})|(\d{11}))\b", re.I)


def _germ_letter_entries(lines: List[str], *, explicit_batch: bool) -> Dict:
    text = "\n".join(lines)
    ids = list(_GERM_LOT_ID.finditer(text))
    result = {}
    conflicts = set()
    for index, match in enumerate(ids):
        batch, lot, legacy_lot = match.groups()
        if bool(batch) != explicit_batch:
            continue
        key = (batch.upper(), lot) if batch else legacy_lot
        end = ids[index + 1].start() if index + 1 < len(ids) else len(text)
        context = "\n".join(text[match.end():end].splitlines()[:5])
        percentages = {
            Decimal(value.replace(",", "."))
            for value in re.findall(r"(?<![\d.,-])(\d{1,3}(?:[.,]\d+)?)\s*%", context)
        }
        dates = {
            (int(month), int(year))
            for month, year in re.findall(r"(?<![\d/])(\d{1,2})\s*/\s*(\d{4})(?![\d/])", context)
        }
        germ = germ_date = None
        if len(percentages) == 1:
            percentage, = percentages
            if 0 <= percentage <= 100:
                germ = int(percentage) if percentage == percentage.to_integral_value() else float(percentage)
        if len(dates) == 1:
            (month, year), = dates
            if 1 <= month <= 12 and year > 0:
                germ_date = f"{month:02d}/01/{year:04d}"
        if germ is None and germ_date is None:
            continue
        entry = {"Germ": germ, "GermDate": germ_date}
        if key in result and result[key] != entry:
            conflicts.add(key)
        result[key] = entry
    for key in conflicts:
        result.pop(key)
    return result


def _parse_germ_letter_page(lines: List[str]) -> Dict[str, Dict]:
    return _germ_letter_entries(lines, explicit_batch=False)


def _parse_sap_germ_letters(lines: List[str]) -> Dict[Tuple[str, str], Dict]:
    return _germ_letter_entries(lines, explicit_batch=True)


# ─────────────────────────────────────────────────────────────────────────────
# PACKING LIST PARSER
# ─────────────────────────────────────────────────────────────────────────────

def _normalize_seed_size(value: Optional[str]) -> Optional[str]:
    if value is None:
        return None
    if re.fullmatch(r"NOT\s+SIZED", value.strip(), re.IGNORECASE):
        return "UNSZ"
    return value.replace(",", ".")


def _parse_packing_list_page(lines: List[str]) -> Dict[str, Dict]:
    result: Dict[str, Dict] = {}

    for i, line in enumerate(lines):
        if not re.search(r"(?i)\bLot\s+Number:", line):
            continue

        combined = line
        if i + 1 < len(lines):
            combined += " " + lines[i + 1]

        lot_m = re.search(r"\b(\d{11})\b", combined)
        if not lot_m:
            continue
        lot_no = lot_m.group(1)
        data   = result.setdefault(lot_no, {})

        sc_m = re.search(r"S/C\s*:\s*([\d.,]+)", combined)
        if sc_m and "SeedCount" not in data:
            sc = int(to_float(sc_m.group(1)))
            if sc > 0:
                data["SeedCount"] = sc

        window_start = max(0, i - 20)
        window = lines[window_start : i]

        for j, w_line in enumerate(window):
            if re.match(r"^Seed\s+Form\s*:\s*$", w_line, re.IGNORECASE):
                if j + 1 < len(window):
                    val = window[j + 1].strip()
                    if val and not re.match(r"^(Seed\s+(Size|Form|Count)|Treated|Order|Customer)", val, re.IGNORECASE):
                        data.setdefault("SeedForm", val)
            elif re.match(r"^Seed\s+Form:\s+\S+", w_line, re.IGNORECASE):
                val = re.sub(r"^Seed\s+Form:\s*", "", w_line, flags=re.IGNORECASE).strip()
                if val:
                    data.setdefault("SeedForm", val)

            if re.match(r"^Seed\s+Size\s*:\s*$", w_line, re.IGNORECASE):
                if j + 1 < len(window):
                    val = window[j + 1].strip()
                    if val and not re.match(r"^(Seed|Treated)", val, re.IGNORECASE):
                        data.setdefault("SeedSize", val.replace(",", "."))
            elif re.match(r"^Seed\s+Size:\s+\S+", w_line, re.IGNORECASE):
                val = re.sub(r"^Seed\s+Size:\s*", "", w_line, flags=re.IGNORECASE).strip()
                if val:
                    data.setdefault("SeedSize", val.replace(",", "."))

    return result


# ─────────────────────────────────────────────────────────────────────────────
# STANDARD INVOICE HEADER PARSER
# ─────────────────────────────────────────────────────────────────────────────

def _parse_standard_invoice_header(lines: List[str]) -> Tuple[Optional[str], Optional[str]]:
    invoice_no: Optional[str] = None
    po_no:      Optional[str] = None
    text = "\n".join(lines)

    if m := re.search(r"Invoice\s+Number[:\s]+(\d{9})", text, re.IGNORECASE):
        invoice_no = m.group(1)

    for i, line in enumerate(lines):
        if re.search(r"Customer\s+P\.?O\.?\s+Number", line, re.IGNORECASE):
            search = " ".join(lines[i : i + 6])
            if m := re.search(r"\b(\d{5})\b", search):
                po_no = f"PO-{m.group(1)}"
            break

    if not po_no:
        for i, line in enumerate(lines):
            if re.search(r"(Cus\.?\s*P\.?O\.?|P\.O\.\s*Number|Purchase Order)", line, re.IGNORECASE):
                search = " ".join(lines[i : i + 4])
                if m := re.search(r"\b(\d{5})\b", search):
                    po_no = f"PO-{m.group(1)}"
                    break

    if not po_no:
        for line in lines[:50]:
            line_stripped = line.strip()
            if re.match(r"^\d{5}$", line_stripped):
                po_no = f"PO-{line_stripped}"
                break

    return invoice_no, po_no


# ─────────────────────────────────────────────────────────────────────────────
# CUSTOMS INVOICE PARSER
# ─────────────────────────────────────────────────────────────────────────────

def _extract_po_from_customs_lines(lines: List[str]) -> Optional[str]:
    for i, line in enumerate(lines):
        if re.search(r"Cus\.?\s*P\.?O\.?", line, re.IGNORECASE):
            search = " ".join(lines[i : i + 4])
            if m := re.search(r"\b(\d{5})\b", search):
                return f"PO-{m.group(1)}"
    return None


def _parse_customs_invoice_pages(
    lines:         List[str],
    quality_map:   Dict[str, Dict],
    germ_map:      Dict[str, Dict],
    packing_map:   Dict[str, Dict],
    pkg_desc_list: List[str],
) -> Tuple[List[Dict], Optional[str]]:
    po_number = _extract_po_from_customs_lines(lines)
    print(f"\nDEBUG [customs_invoice_parser]: Total lines to parse: {len(lines)}")
    print(f"DEBUG [customs_invoice_parser]: PO found: {po_number}")

    hs_hits = [i for i, ln in enumerate(lines) if re.match(r"^H-S\s*Code\s*:", ln, re.IGNORECASE)]
    print(f"DEBUG [customs_invoice_parser]: H-S Code hits ({len(hs_hits)} found):")

    items: List[Dict] = []
    n = len(lines)

    for idx, i in enumerate(hs_hits):
        print(f"\nDEBUG [customs_invoice_parser]: --- H-S block at line {i} ---")
        
        # Isolate the block lines until the next H-S Code
        end_i = hs_hits[idx+1] if idx + 1 < len(hs_hits) else min(i + 50, n)
        block_lines = lines[i:end_i]

        variety        = ""
        pkg_size_str   = ""
        pkg_size_seeds = 0
        treatment      = "Untreated"
        lot_no: Optional[str] = None
        lot_ea         = 0
        origin         = ""
        amount         = 0.0

        for j, bl in enumerate(block_lines):
            bl_strip = bl.strip()
            
            # --- Kind / Variety ---
            if re.match(r"^Kind/variety\s*:", bl_strip, re.IGNORECASE):
                val = _read_label_value(block_lines, j, "Kind/variety")
                if val: variety = val.strip()

            # --- Package Size (with lock to prevent overwriting) ---
            if re.match(r"^Package\s+Size\s*:", bl_strip, re.IGNORECASE):
                val = _read_label_value(block_lines, j, "Package Size")
                if val:
                    pkg_size_str = val.strip()
            elif not pkg_size_str and ("SDS" in bl_strip.upper() or "SEEDS" in bl_strip.upper()):
                # Only lock in if it has numbers (a real size) and isn't a company name
                if re.search(r"\d", bl_strip) and not re.match(r"^(Kind/variety|Lot Number|H-S Code)", bl_strip, re.IGNORECASE):
                    pkg_size_str = bl_strip

            # --- Treated With ---
            if re.match(r"^Treated\s+With\s*:", bl_strip, re.IGNORECASE):
                val = _read_label_value(block_lines, j, "Treated With")
                if val:
                    t_val = val.strip().capitalize()
                    if t_val.upper() == "UNTREATED": treatment = "Untreated"
                    elif t_val.upper() == "TREATED": treatment = "Treated"

            # --- Lot Number ---
            if re.match(r"^Lot\s+Number\s*:", bl_strip, re.IGNORECASE):
                val = _read_label_value(block_lines, j, "Lot Number")
                if val:
                    if lot_m := re.search(r"\b(\d{11})\b", val):
                        lot_no = lot_m.group(1)
                    if ea_m := re.search(r"\b(\d+)\s*EA\b", val, re.IGNORECASE):
                        lot_ea = int(ea_m.group(1))

            # --- Origin ---
            if re.match(r"^[A-Z][A-Za-z ]+\s+Origin\*?\s*$", bl_strip):
                country = re.sub(r"\s*Origin\*?\s*$", "", bl_strip, flags=re.IGNORECASE).strip()
                origin = convert_to_alpha2(country)

        # Secondary pass for Quantity (EA) and Amount (Price)
        for bl in block_lines:
            bl_strip = bl.strip()
            
            # If Lot line missed the EA quantity, check elsewhere in block
            if not lot_ea:
                if ea_m := re.search(r"\b(\d+)\s*EA\b", bl_strip, re.IGNORECASE):
                    lot_ea = int(ea_m.group(1))

            # Find Amount: Highest European number with exactly 2 decimal places
            # Ignore 8-digit H-S codes or 11-digit lot numbers
            if lot_no and not re.match(r"^\d{8}$", bl_strip) and not re.search(r"\b\d{11}\b", bl_strip):
                amt_m = re.search(r"([\d.]+,\d{2})\s*$", bl_strip)
                if amt_m:
                    candidate = to_float(amt_m.group(1))
                    # Avoid grabbing unit price by selecting the largest
                    if candidate > amount and candidate < 1000000 and candidate != float(lot_ea):
                        amount = candidate

        # --- Data Formulation ---
        if pkg_size_str:
            if ps_m := re.search(r"(?:of\s+)?([\d.,]+)\s*SDS", pkg_size_str, re.IGNORECASE):
                pkg_size_seeds = int(to_float(ps_m.group(1)))

        if lot_no and (variety or pkg_size_str):
            # Perfect description formatting with comma
            if pkg_size_seeds > 0:
                description = f"{variety.upper()} {pkg_size_seeds:,} SDS".strip()
            else:
                description = f"{variety.upper()} {pkg_size_str}".strip() or f"Item for Lot {lot_no}"

            if pkg_size_seeds > 0 and lot_ea > 0:
                total_qty = (lot_ea * pkg_size_seeds) / 1000.0
            else:
                total_qty = float(lot_ea)

            usd_cost = round(amount / total_qty, 2) if total_qty > 0 else 0.0
            pkg_desc_str = f"{pkg_size_seeds:,} SEEDS" if pkg_size_seeds > 0 else \
                           find_best_nunhems_package_description(description, pkg_desc_list)

            q_data = quality_map.get(lot_no, {})
            g_data = germ_map.get(lot_no, {})
            p_data = packing_map.get(lot_no, {})

            print(f"  -> ITEM CREATED: {description}, qty={total_qty}, price={amount}, cost={usd_cost}")

            items.append({
                "VendorInvoiceNo":        None,
                "PurchaseOrder":          po_number,
                "VendorItemDescription":  description,
                "VendorLotNo":            lot_no,
                "OriginCountry":          origin,
                "VendorTreatment":        treatment,
                "TreatmentsDescription":  "",
                "TreatmentsDescription2": "",
                "TotalQuantity":          total_qty,
                "TotalPrice":             amount,
                "USD_Actual_Cost_$":      f"{usd_cost:.2f}",
                "PackageDescription":     pkg_desc_str,
                "Germ":                   g_data.get("Germ"),
                "GermDate":               g_data.get("GermDate"),
                "SeedCount":              p_data.get("SeedCount"),
                "SeedForm":               p_data.get("SeedForm"),
                "SeedSize":               _normalize_seed_size(p_data.get("SeedSize")),
                "GrowerGerm":             q_data.get("GrowerGerm"),
                "GrowerGermDate":         q_data.get("GrowerGermDate"),
                "Purity":                 q_data.get("Purity"),
                "Inert":                  q_data.get("Inert"),
            })

    print(f"\nDEBUG [customs_invoice_parser]: Extracted {len(items)} items total.")
    return items, po_number


# ─────────────────────────────────────────────────────────────────────────────
# NEW INVOICE AND PICKING LIST FORMAT
# ─────────────────────────────────────────────────────────────────────────────

class NunhemsInvoiceError(ValueError):
    """The invoice cannot be reconciled into complete lot rows."""


class _UnreadableSapInvoice(NunhemsInvoiceError):
    """Try a second reading of the PDF before giving up on this invoice."""


_SAP_HEADER = r"^Invoice\s+Number\s*/\s*Date"
_SAP_INVOICE = re.compile(rf"{_SAP_HEADER}\s*:?\s*(\d{{10}})\s*/[^\n]*", re.M | re.I)
_SAP_PICKING = re.compile(r"^Our\s+Delivery\s+Number\*?\s*/\s*Date\s*:?\s*(\d{10})\s*/", re.M | re.I)
_SAP_ORDER = re.compile(r"^Your\s+Order\s+Number\s*/\s*Date\s*:?\s*(?:PO-)?(\d{5})\s*/", re.M | re.I)
_SAP_TITLE = re.compile(r"^Invoice(?:\s*\(Copy\))?$", re.M | re.I)
_SAP_ITEM = re.compile(r"^\d{1,6}\s+(\d{10})(?:[ \t]*\n|[ \t]+)", re.M)
_SAP_BATCH = re.compile(r"(?<!\S)Batch\s*:?\s*([A-Z0-9]{10})(?=\s|$)", re.I)
_SAP_LOT = re.compile(r"(?<!\S)Lot\s+number\s*:?\s*(\d{7,11})(?=\s|$)", re.I)
_SAP_PAGE = re.compile(r"^Page\s*:\s*(\d{1,6})\s*/\s*(\d{1,6})", re.M | re.I)
_SAP_TABLE = re.compile(
    r"^Item\s+Material\s+Description\s+(?:Order\s+)?Quantity\s+Net\s+Weight\s+Gross\s+Weight"
    r"\s+Price\s*/\s*Unit\s+Amount(?:\s+\(USD\))?[ \t]*(?:\n|$)",
    re.M | re.I,
)
_US_INTEGER = r"(?:\d{1,3}(?:,\d{3})+|\d+)"
_US_NUMBER = rf"{_US_INTEGER}(?:\.\d+)?"
_USD_AMOUNT = rf"{_US_INTEGER}\.\d{{2}}"
_SAP_PRICE = re.compile(
    rf"(?<!\S)(?P<rate>{_US_NUMBER})\s*USD\s*/\s*(?P<basis>{_US_NUMBER})\s*THS\b",
    re.I,
)
_SAP_QUANTITY = re.compile(rf"(?<!\S)({_US_NUMBER})\s*THS\b", re.I)
_SAP_PACKAGES = re.compile(rf"(?<!\S)({_US_NUMBER})\s*PC\b", re.I)
_SAP_SUBTOTAL = re.compile(
    rf"^Total\s+Excl\.?\s+Tax\s*:?\s*({_USD_AMOUNT})\s*USD\b", re.M | re.I,
)
_SAP_PAGE_GAP = "\n\x00\n"


def _sap_text(lines):
    return "\n".join(" ".join(line.split()).replace("−", "-") for line in lines if line.strip())


def _sap_invoice_pages(pages):
    invoices = defaultdict(list)
    for lines in pages:
        text = _sap_text(lines)
        if (invoice := _SAP_INVOICE.search(text)) and (
            _SAP_TITLE.search(text) or _SAP_TABLE.search(text) or _SAP_SUBTOTAL.search(text)
        ):
            invoices[invoice[1]].append(text)
    return invoices


def _sap_invoice_issue(issues, error):
    if issues is None:
        raise error
    issues.append(str(error))


def _sap_invoice_body(label, pages, issues):
    records = []
    totals = set()
    numbered_pages = defaultdict(set)
    for page in pages:
        marker = _SAP_PAGE.search(page)
        number = int(marker[1]) if marker else None
        records.append((number, page))
        if marker:
            totals.add(int(marker[2]))
            numbered_pages[number].add(page)

    numbers = [number for number, _ in records if number is not None]
    incomplete = bool(numbers) and (
        totals != {len(pages)} or len(set(numbers)) != len(numbers) or not all(1 <= n <= len(pages) for n in numbers)
    )
    if incomplete:
        _sap_invoice_issue(issues, _UnreadableSapInvoice(
            f"{label} has missing or repeated pages. Check the available rows against the complete invoice."
        ))
        # Count identical copies once. Conflicting copies cannot establish which values belong to the lot.
        records = list(dict.fromkeys(
            (number, page) for number, page in records
            if number is None or len(numbered_pages[number]) == 1
        ))
    if records and all(number is not None for number, _ in records):
        records.sort()

    body = ""
    previous_number = None
    for number, page in records:
        if body and incomplete and (number is None or previous_number is None or number != previous_number + 1):
            # Do not pick up lot details from an unseen material on the other side of the gap.
            body += _SAP_PAGE_GAP
        if body and (table := _SAP_TABLE.search(page)):
            page = page[table.end():]
        elif body and (header := _SAP_INVOICE.search(page)):
            _, _, page = page[header.end():].partition("\n")
        body += "\n" + page
        previous_number = number
    if body and incomplete and (previous_number is None or any(total > previous_number for total in totals)):
        body += _SAP_PAGE_GAP
    return body


def _sap_decimal(value):
    return Decimal(value.replace(",", ""))


def _sap_price_fields(block, line_label, issues):
    prices = list(_SAP_PRICE.finditer(block))
    if len(prices) > 1:
        _sap_invoice_issue(issues, NunhemsInvoiceError(
            f"{line_label} has multiple price rows. Check the unit price on the invoice."
        ))
    elif not prices:
        _sap_invoice_issue(issues, _UnreadableSapInvoice(
            f"{line_label} is missing a readable unit price or line amount."
        ))

    quantities = [
        match for match in _SAP_QUANTITY.finditer(block)
        if not block[:match.start()].rstrip().endswith("/")
        and all(match.end() <= price.start() or match.start() >= price.end() for price in prices)
    ]
    quantity = _sap_decimal(quantities[0][1]) if len(quantities) == 1 else None
    if quantity is None or quantity <= 0:
        _sap_invoice_issue(issues, _UnreadableSapInvoice(
            f"{line_label} is missing a readable positive quantity."
        ))
        quantity = None

    gross = None
    if len(prices) == 1:
        price, = prices
        amount = re.match(rf"\s*({_USD_AMOUNT})(?=\s|$)", block[price.end():])
        rate, basis = map(_sap_decimal, (price["rate"], price["basis"]))
        if not amount or basis <= 0:
            _sap_invoice_issue(issues, _UnreadableSapInvoice(
                f"{line_label} is missing a readable unit-price basis or line amount."
            ))
        else:
            gross = _sap_decimal(amount[1])
            if quantity is not None:
                # The printed unit price may be rounded more than the rate used for billing.
                rounding = Decimal(1).scaleb(rate.as_tuple().exponent) * quantity / basis / 2 + Decimal("0.005")
                if abs(rate * quantity / basis - gross) > rounding:
                    _sap_invoice_issue(issues, _UnreadableSapInvoice(
                        f"{line_label} has a line amount that does not match its quantity and unit price."
                    ))
                    gross = None

    description_end = min((match.start() for match in prices + quantities), default=len(block))
    description = block[:description_end]
    packages = _SAP_PACKAGES.search(description)
    if packages:
        description = description[:packages.start()]
    return " ".join(description.split()), quantity, gross, _sap_decimal(packages[1]) if packages else None


def _sap_field(label, value, text):
    return re.search(rf"^{label}\s*:?\s*({value})[ \t]*$", text, re.M | re.I)


def _sap_item_blocks(text):
    starts = list(_SAP_ITEM.finditer(text))
    for index, start in enumerate(starts):
        end = starts[index + 1].start() if index + 1 < len(starts) else len(text)
        yield start[1], text[start.end():end]


def _sap_invoice_item_blocks(text):
    sections = text.split(_SAP_PAGE_GAP)
    for index, section in enumerate(sections):
        rows = list(_sap_item_blocks(section))
        for row_index, (material, block) in enumerate(rows):
            ends_at_gap = index < len(sections) - 1 and row_index == len(rows) - 1
            yield material, block, ends_at_gap


def _check_sap_ocr_identity(invoice_no, native_pages, items):
    native_text = "\n".join(native_pages)
    orders = set(_SAP_ORDER.findall(native_text))
    if orders and {items[0]["PurchaseOrder"]} != {f"PO-{order}" for order in orders}:
        raise NunhemsInvoiceError(f"Invoice {invoice_no}: OCR returned a different customer PO number.")
    subtotals = list(_SAP_SUBTOTAL.finditer(native_text))
    if subtotals:
        total = sum(Decimal(str(item["TotalPrice"])) for item in items)
        if {total} != {_sap_decimal(subtotal[1]) for subtotal in subtotals}:
            raise NunhemsInvoiceError(f"Invoice {invoice_no}: OCR returned a different USD subtotal.")
        native_text = native_text[:subtotals[-1].start()]

    by_material = defaultdict(list)
    for item in items:
        by_material[item["VendorItemNumber"]].append(item)
    for material, block in _sap_item_blocks(native_text):
        lots = set(_SAP_LOT.findall(block))
        batches = {batch.upper() for batch in _SAP_BATCH.findall(block)}
        if not any(
            (not lots or lots == {item["VendorLotNo"]}) and
            (not batches or batches == {item["VendorBatchNo"]})
            for item in by_material[material]
        ):
            raise NunhemsInvoiceError(
                f"Invoice {invoice_no}, material {material}: OCR conflicts with the readable material, batch, or lot details."
            )


def _sap_picking_references(documents):
    references = defaultdict(set)
    for _, pages, _ in documents:
        by_delivery = defaultdict(list)
        for lines in pages:
            text = _sap_text(lines)
            if "Picking List" in lines and (delivery := _SAP_PICKING.search(text)):
                by_delivery[delivery[1]].append(text)
        for delivery, pages in by_delivery.items():
            for material, item in _sap_item_blocks("\n".join(pages)):
                batches = list(_SAP_BATCH.finditer(item))
                for index, batch in enumerate(batches):
                    end = batches[index + 1].start() if index + 1 < len(batches) else len(item)
                    details = item[batch.end():end]
                    lot = _SAP_LOT.search(details)
                    phyto = _sap_field(r"Phyto\s+number", r"\d{6,11}", details)
                    if lot and phyto:
                        references[delivery, material, lot[1], batch[1]].add(phyto[1])
    return references


def _sap_early_payment_discount(invoice_lines, footer, subtotal):
    terms = re.findall(r"^Terms of payment\b[ \t]*:?[ \t]*(?:\n[ \t]*)?([^\n]+)$", invoice_lines, re.M | re.I)
    rates = {
        Decimal(rate.replace(",", "."))
        for term in terms
        for rate in re.findall(r"\b(\d+(?:[.,]\d+)?)\s*%\s+discount\b", term, re.I)
    }
    if len(rates) != 1:
        return None
    rate, = rates
    if not 0 < rate < 100:
        return None

    printed = re.search(rf"^Early Payment Discount\s+({_USD_AMOUNT})\s+USD\b", footer, re.M | re.I)
    if printed:
        calculated = (subtotal * rate / 100).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
        if calculated != Decimal(printed[1].replace(",", "")):
            return None
    return format(rate.normalize(), "f")


def _sap_unique_field(values, issues, label, name):
    if len(values) == 1:
        return next(iter(values))
    error = (
        NunhemsInvoiceError(f"{label} has conflicting {name}s.") if values
        else _UnreadableSapInvoice(f"{label} is missing a readable {name}.")
    )
    _sap_invoice_issue(issues, error)
    return None


def _parse_sap_invoice(
    invoice_no, pages, picking_refs, certificates, germ_letters, germ_map, pkg_desc_list, *, issues=None, source=None,
):
    label = f"Invoice {invoice_no}" if invoice_no else source
    text = "\n".join(pages)
    order = _sap_unique_field(set(_SAP_ORDER.findall(text)), issues, label, "customer PO number")
    delivery = _sap_field(r"Delivery\s+Number", r"\d{10}", text)
    delivery_no = delivery[1] if delivery else None
    body = _sap_invoice_body(label, pages, issues)
    subtotals = list(_SAP_SUBTOTAL.finditer(body))
    printed_subtotal = None
    if not subtotals:
        _sap_invoice_issue(issues, _UnreadableSapInvoice(
            f"{label} is missing its USD subtotal. Check that all pages were uploaded."
        ))
    elif len({_sap_decimal(subtotal[1]) for subtotal in subtotals}) > 1:
        _sap_invoice_issue(issues, NunhemsInvoiceError(f"{label} has conflicting USD subtotals."))
    else:
        printed_subtotal = _sap_decimal(subtotals[-1][1])
    invoice_lines = body[:subtotals[-1].start()] if subtotals else body
    payment_discount = None
    if printed_subtotal is not None:
        payment_discount = _sap_early_payment_discount(text, body[subtotals[-1].end():], printed_subtotal)

    items = []
    extracted_total = Decimal(0)
    for material, block, ends_at_gap in _sap_invoice_item_blocks(invoice_lines):
        line_label = f"{label}, material {material}"
        lot = _sap_unique_field(set(_SAP_LOT.findall(block)), issues, line_label, "lot number")
        batch = _sap_unique_field(
            {batch.upper() for batch in _SAP_BATCH.findall(block)}, issues, line_label, "batch number",
        )
        description, quantity, amount, package_count = _sap_price_fields(block, line_label, issues)
        if ends_at_gap and amount is not None:
            _sap_invoice_issue(issues, _UnreadableSapInvoice(f"{line_label} may continue on a missing page."))
            amount = None
        if not description:
            _sap_invoice_issue(issues, _UnreadableSapInvoice(f"{line_label} is missing its item description."))
            description = f"Material {material}"
        package = re.search(r"\b(\d+(?:[.,]\d{3})*)\s+SDS\b", description, re.I)
        package_seeds = int(re.sub(r"[.,]", "", package[1])) if package else None
        if package_seeds and package_count is not None and quantity is not None:
            if package_count * package_seeds != quantity * 1000:
                _sap_invoice_issue(
                    issues,
                    _UnreadableSapInvoice(f"{line_label} has a package count that does not match its seed quantity."),
                )
                quantity = None

        # The printed subtotal includes line discounts. The optional early-payment discount follows it.
        if amount is not None:
            discounts = re.findall(
                rf"^[^\n]*\bDiscount\s*:?\s*[\d.,]+\s*%\s*-\s*({_USD_AMOUNT})(?=\s|$)", block, re.M | re.I
            )
            amount -= sum(map(_sap_decimal, discounts))
            extracted_total += amount

        origin = _sap_field(r"Country\s+of\s+Origin", r"[A-Za-z ]+", block)
        treatment = _sap_field(r"Seed\s+Treatment\s*:?\s*[A-Z0-9]+\s*-", r"[^\n]+", block)
        crop = _sap_field("Crop", r"[^\n]+", block)
        seed_form = _sap_field(r"Seed\s+form\s*:?\s*[A-Z0-9]+\s*-", r"[^\n]+", block)
        seed_count = _sap_field(r"Seed\s+count\s*/\s*KG", r"\d+(?:\.\d{3})*", block)
        size_range = re.search(r"\b(\d+[.,]\d+\s*-\s*\d+[.,]\d+)\s+\w+\(ES?\) OF\b", description)
        unsized = re.search(r"\bNOT\s+SIZED\b", description, re.IGNORECASE)
        seed_size = None
        if size_range:
            seed_size = size_range[1]
        elif unsized:
            seed_size = unsized[0]
        variety = None
        if crop and seed_form:
            variety = re.match(
                rf"^{re.escape(crop[1])}\s+(?:HYBRID\s+)?(?!HYBRID\b)(.+?)\s+{re.escape(seed_form[1])}\b",
                description,
                re.IGNORECASE,
            )

        phyto_numbers = picking_refs.get((delivery_no, material, lot, batch), set())
        cert_ids = ({lot} | phyto_numbers if len(phyto_numbers) == 1 else {lot}) if lot else set()
        matches = [data for ref in cert_ids for data in certificates.get((batch, ref), [])] if batch else []
        # Require the full lot number when OCR reads the batch's initial I as a 1.
        if not matches and lot and batch and batch.startswith("I") and len(lot) == 11:
            matches = certificates.get(("1" + batch[1:], lot), [])
        quality = matches[0] if matches and all(data == matches[0] for data in matches) else {}
        items.append({
            "VendorInvoiceNo": invoice_no,
            "PurchaseOrder": f"PO-{order}" if order else None,
            "VendorItemNumber": material,
            "VendorItemDescription": description,
            "VendorVariety": variety[1] if variety else None,
            "VendorLotNo": lot,
            "VendorBatchNo": batch,
            "OriginCountry": convert_to_alpha2(origin[1]) if origin else "",
            "VendorTreatment": ("Untreated" if treatment[1].upper() == "UNTREATED" else "Treated") if treatment else "",
            "TotalQuantity": float(quantity) if quantity is not None else None,
            "TotalPrice": float(amount) if amount is not None else None,
            "USD_Actual_Cost_$": f"{amount / quantity:.4f}" if amount is not None and quantity else None,
            "EarlyPaymentDiscountPercent": payment_discount,
            "PackageDescription": f"{package_seeds:,} SEEDS" if package_seeds else
                                  find_best_nunhems_package_description(description, pkg_desc_list),
            "SeedCount": int(seed_count[1].replace(".", "")) if seed_count else quality.get("SeedCount"),
            "SeedForm": seed_form[1] if seed_form else None,
            "SeedSize": _normalize_seed_size(seed_size),
            **{key: quality.get(key) for key in ("GrowerGerm", "GrowerGermDate", "Purity", "Inert")},
            **germ_letters.get((batch, lot), germ_map.get(lot, {})),
        })

    if not items:
        _sap_invoice_issue(issues, _UnreadableSapInvoice(f"{label} has no readable material lines."))
    elif (
        printed_subtotal is not None and all(item["TotalPrice"] is not None for item in items)
        and extracted_total != printed_subtotal
    ):
        _sap_invoice_issue(issues, _UnreadableSapInvoice(
            f"{label} line amounts do not match the USD subtotal "
            f"({extracted_total:,.2f} extracted, {printed_subtotal:,.2f} printed). Check the line prices and invoice pages."
        ))
    return items


# ─────────────────────────────────────────────────────────────────────────────
# PUBLIC INTERFACE
# ─────────────────────────────────────────────────────────────────────────────

def extract_nunhems_data_from_bytes(
    pdf_files:     List[Tuple[str, bytes]],
    pkg_desc_list: List[str],
    *,
    issues: Optional[List[str]] = None,
) -> Dict[str, List[Dict]]:
    """Extract invoice rows. Supplying issues keeps partial rows available for manual review."""
    if not pdf_files:
        return {}
    if len({filename for filename, _ in pdf_files}) != len(pdf_files):
        raise NunhemsInvoiceError("Rename the PDFs so each has a distinct filename, then upload them again.")

    print(f"\n{'='*60}")
    print(f"DEBUG: extract_nunhems_data_from_bytes called with {len(pdf_files)} file(s):")

    # ── Step 1: Build auxiliary lookup maps ──────────────────────────────────
    print(f"\nDEBUG: === Step 1: Building auxiliary maps ===")
    quality_map: Dict[str, Dict] = {}
    legacy_germ_records = defaultdict(list)
    packing_map: Dict[str, Dict] = {}
    sap_certificates = defaultdict(list)
    sap_germ_letters = defaultdict(list)
    document_bytes = dict(pdf_files)
    documents = []
    for filename, pdf_bytes in pdf_files:
        try:
            pages, info = _get_pages_with_info(pdf_bytes, filename)
        except NunhemsInvoiceError as exc:
            if issues is None:
                raise
            issues.append(str(exc))
            continue
        if issues is not None and info.get("ocr_error"):
            issues.append(info["ocr_error"])
        documents.append((filename, pages, info))

    for _, pages, _ in documents:
        for pg_num, page_lines in enumerate(pages, 1):
            ptype = _classify_page_debug(page_lines, pg_num)
            if ptype == "quality_cert":
                result = _parse_quality_cert_page(page_lines)
                quality_map.update(result)
                if ref := _parse_sap_certificate_ref(page_lines):
                    sap_certificates[ref].append(_parse_quality_fields(page_lines))
            elif ptype == "germ_letter":
                for lot, data in _parse_germ_letter_page(page_lines).items():
                    legacy_germ_records[lot].append(data)
                for ref, data in _parse_sap_germ_letters(page_lines).items():
                    sap_germ_letters[ref].append(data)
            elif ptype == "packing_list":
                result = _parse_packing_list_page(page_lines)
                for lot, lot_data in result.items():
                    existing = packing_map.setdefault(lot, {})
                    for k, v in lot_data.items():
                        if v and k not in existing:
                            existing[k] = v

    # ── Step 2: Find vendor invoice number ───────────────────────────────────
    print(f"\nDEBUG: === Step 2: Searching for standard invoice ===")
    global_invoice_no: Optional[str] = None
    global_po_no:      Optional[str] = None

    for _, pages, _ in documents:
        page_types = [_classify_page(p) for p in pages]
        if "standard_invoice" in page_types:
            flat = [l for p in pages for l in p]
            inv_no, po_no = _parse_standard_invoice_header(flat)
            global_invoice_no = inv_no
            global_po_no      = po_no
            print(f"  -> Found standard invoice: inv_no={inv_no}, po_no={po_no}")
            break

    # ── Step 3: Extract items from customs invoice pages ─────────────────────
    print(f"\nDEBUG: === Step 3: Extracting invoice items ===")
    grouped_results: Dict[str, List[Dict]] = {}
    picking_refs = _sap_picking_references(documents)
    sap_groups = {}
    germ_letters = _agreed_germ_data(sap_germ_letters)
    germ_map = _agreed_germ_data(legacy_germ_records)
    # Older customs invoices identify 11-digit lots without a separate batch column.
    for (_, lot), records in sap_germ_letters.items():
        if len(lot) == 11:
            legacy_germ_records[lot].extend(records)
    customs_germ_map = _agreed_germ_data(legacy_germ_records)

    for filename, pages, info in documents:
        ocr_invoices = None
        unreadable_headers = [
            index for index, page in enumerate(map(_sap_text, pages))
            if _SAP_TITLE.search(page) and (re.search(_SAP_HEADER, page, re.M | re.I) or _SAP_TABLE.search(page))
            and not _SAP_INVOICE.search(page)
        ]
        replaced_headers = defaultdict(dict)
        unidentified_pages = []
        if unreadable_headers:
            ocr_invoices = _sap_ocr_invoices(document_bytes[filename], filename, info)
            ocr_pages = info.get("ocr_pages", [])
            pages = list(pages)
            for index in unreadable_headers:
                if len(ocr_pages) == len(pages):
                    recovered = _sap_invoice_pages([ocr_pages[index]])
                    if recovered:
                        invoice_no, = recovered
                        recovered_page, = recovered[invoice_no]
                        replaced_headers[invoice_no][recovered_page] = _sap_text(pages[index])
                        pages[index] = ocr_pages[index]
                        continue
                exc = NunhemsInvoiceError(f"Could not read the Nunhems invoice number in {filename}, page {index + 1}.")
                _sap_invoice_issue(issues, exc)
                unidentified_pages.append((index + 1, _sap_text(pages[index])))
        sap_pages = _sap_invoice_pages(pages)
        if sap_pages or unidentified_pages:
            po_number = None
            args = (picking_refs, sap_certificates, germ_letters, germ_map, pkg_desc_list)
            for invoice_no, invoice_pages in sap_pages.items():
                if invoice_no in sap_groups:
                    exc = NunhemsInvoiceError(f"Invoice {invoice_no} appears in more than one PDF. Upload one copy.")
                    if issues is None:
                        raise exc
                    issues.append(str(exc))
                    grouped_results.pop(sap_groups[invoice_no], None)
                    continue
                group = filename if len(sap_pages) == 1 else f"{filename} ({invoice_no})"
                sap_groups[invoice_no] = group
                replaced = replaced_headers.get(invoice_no, {})
                try:
                    try:
                        items = _parse_sap_invoice(invoice_no, invoice_pages, *args)
                    except _UnreadableSapInvoice as native_error:
                        if ocr_invoices is None:
                            ocr_invoices = _sap_ocr_invoices(document_bytes[filename], filename, info)
                        if invoice_no not in ocr_invoices:
                            raise
                        try:
                            items = _parse_sap_invoice(invoice_no, ocr_invoices[invoice_no], *args)
                        except NunhemsInvoiceError:
                            raise native_error from None
                        _check_sap_ocr_identity(invoice_no, invoice_pages, items)
                    if replaced:
                        _check_sap_ocr_identity(invoice_no, list(replaced.values()), items)
                except NunhemsInvoiceError:
                    if issues is None:
                        raise
                    # Keep the native reading when OCR cannot recover the complete invoice consistently.
                    native_pages = [replaced.get(page, page) for page in invoice_pages]
                    items = _parse_sap_invoice(invoice_no, native_pages, *args, issues=issues)
                if items:
                    grouped_results[group] = items
                    po_number = items[0]["PurchaseOrder"]
            if unidentified_pages:
                # Without an invoice number, do not assume that separate pages belong to the same invoice.
                for page_no, page in unidentified_pages:
                    label = f"{filename} (page {page_no})"
                    items = _parse_sap_invoice(None, [page], *args, issues=issues, source=label)
                    if items:
                        grouped_results[label] = items
            log_processing_event(vendor="Nunhems", filename=filename, extraction_info=info,
                                 po_number=po_number if len(sap_pages) == 1 else None)
            continue

        customs_lines: List[str] = []
        for pg_num, page_lines in enumerate(pages, 1):
            ptype = _classify_page(page_lines)
            if ptype == "customs_invoice":
                customs_lines.extend(page_lines)

        if not customs_lines:
            log_processing_event(vendor="Nunhems", filename=filename, extraction_info=info, po_number=global_po_no)
            continue

        items, po_number = _parse_customs_invoice_pages(
            customs_lines, quality_map, customs_germ_map, packing_map, pkg_desc_list
        )

        effective_po = po_number or global_po_no
        for item in items:
            if global_invoice_no and not item.get("VendorInvoiceNo"):
                item["VendorInvoiceNo"] = global_invoice_no
            if effective_po and not item.get("PurchaseOrder"):
                item["PurchaseOrder"] = effective_po

        log_processing_event(vendor="Nunhems", filename=filename, extraction_info=info, po_number=effective_po)

        if items:
            grouped_results[filename] = items

    print(f"\nDEBUG: === Final result: {len(grouped_results)} file(s) with data ===")
    print(f"{'='*60}\n")
    return grouped_results


def _agreed_germ_data(records):
    return {
        key: values[0] for key, values in records.items()
        if all(value == values[0] for value in values)
    }


def _sap_ocr_invoices(pdf_bytes, filename, info):
    if "ocr_pages" not in info:
        if info["method"] == "Azure OCR" or "ocr_error" in info:
            return {}
        try:
            info["ocr_pages"] = _read_ocr_pages(pdf_bytes, filename)
        except NunhemsInvoiceError:
            return {}
        info["method"] = "Azure OCR"
    return _sap_invoice_pages(info["ocr_pages"])


def find_best_nunhems_package_description(vendor_desc: str, pkg_desc_list: List[str]) -> str:
    if not vendor_desc or not pkg_desc_list:
        return ""
    if m := re.search(r"([\d,]+)\s+SDS", vendor_desc, re.IGNORECASE):
        try:
            qty_num   = int(m.group(1).replace(",", "").replace(".", ""))
            candidate = f"{qty_num:,} SEEDS"
            if candidate in pkg_desc_list:
                return candidate
        except ValueError:
            pass
    matches = get_close_matches(vendor_desc, pkg_desc_list, n=1, cutoff=0.6)
    return matches[0] if matches else ""


# ─────────────────────────────────────────────────────────────────────────────
# LEGACY FALLBACK
# ─────────────────────────────────────────────────────────────────────────────

def _process_single_nunhems_invoice(
    lines:         List[str],
    quality_map:   dict,
    germ_map:      dict,
    packing_map:   dict,
    pkg_desc_list: List[str],
) -> List[Dict]:
    text_content      = "\n".join(lines)
    vendor_invoice_no = None
    po_number         = None

    if m := re.search(r"Invoice\s+Number[:\s]+([\s\S]*?)\b(\d{9})\b", text_content, re.IGNORECASE):
        vendor_invoice_no = m.group(2)
    if m := re.search(r"Customer\s+P\.?O\.?\s+Number[:\s]+([\s\S]*?)\b(\d{5})\b", text_content, re.IGNORECASE):
        po_number = f"PO-{m.group(2)}"

    items = []
    item_header_indices = [
        i for i, line in enumerate(lines)
        if re.search(r"(\d+[\d,]*)\s+SDS(?!\/LB)", line)
    ]

    for idx, start_i in enumerate(item_header_indices):
        end_i       = item_header_indices[idx + 1] if idx + 1 < len(item_header_indices) else len(lines)
        block_lines = lines[start_i - 2 : end_i]
        block_text  = "\n".join(block_lines)
        sds_line    = lines[start_i]

        packaging_context_match = re.search(r"([\d,]+)\s+SDS", sds_line)
        packaging_context_str   = f"{packaging_context_match.group(1)} SDS" if packaging_context_match else ""
        desc_part1 = lines[start_i - 1].strip() if start_i > 0 else ""
        desc_part2 = lines[start_i + 1].strip() if start_i + 1 < len(lines) else ""
        vendor_item_description = f"{desc_part1} {desc_part2} {sds_line}".strip()

        treatment = "Untreated"
        if "TREATED" in block_text.upper():
            treatment = "Treated"

        unit_price = 0.0
        pq_match   = re.compile(
            r"([\d,]+(?:\.\d{2})?)\s+Net price\s+([\d,]+\.\d{2})", re.IGNORECASE
        ).search(block_text)
        if pq_match:
            unit_price = float(pq_match.group(2).replace(",", ""))

        for l_line in block_lines:
            lot_match = re.search(r"(\d{11})\s*\|\s*([\d,]+)\s*\|", l_line)
            if not lot_match:
                continue
            vendor_lot = lot_match.group(1)
            lot_qty    = int(float(lot_match.group(2).replace(",", "")))
            origin_country = None
            if origin_match := re.search(r"\|\s*([A-Za-z\s]+?)\s+ORIGIN", l_line, re.IGNORECASE):
                origin_country = convert_to_alpha2(origin_match.group(1))
            quality_info = quality_map.get(vendor_lot, {})
            germ_info    = germ_map.get(vendor_lot, {})
            packing_info = packing_map.get(vendor_lot, {})
            package_desc = find_best_nunhems_package_description(packaging_context_str, pkg_desc_list)
            calculated_cost = unit_price / lot_qty if lot_qty else 0.0
            items.append({
                "VendorInvoiceNo":        vendor_invoice_no,
                "PurchaseOrder":          po_number,
                "VendorLotNo":            vendor_lot,
                "VendorItemDescription":  vendor_item_description,
                "OriginCountry":          origin_country,
                "TotalPrice":             round(unit_price, 2),
                "TotalQuantity":          lot_qty,
                "USD_Actual_Cost_$":      f"{calculated_cost:.5f}",
                "VendorTreatment":        treatment,
                "Purity":                 quality_info.get("Purity"),
                "Inert":                  quality_info.get("Inert"),
                "Germ":                   germ_info.get("Germ"),
                "GermDate":               germ_info.get("GermDate"),
                "SeedCount":              packing_info.get("SeedCount"),
                "SeedForm":               packing_info.get("SeedForm"),
                "SeedSize":               _normalize_seed_size(packing_info.get("SeedSize")),
                "GrowerGerm":             quality_info.get("GrowerGerm"),
                "GrowerGermDate":         quality_info.get("GrowerGermDate"),
                "PackageDescription":     package_desc,
            })
    return items

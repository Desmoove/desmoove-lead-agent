#!/usr/bin/env python3
"""
ppp_loan_export.py - PPP loan details for Al (Flexible Resources).

For every lead in `businesses` that matched an SBA PPP record (ppp_jobs is
filled in) and doesn't have its loan details yet, look up the full PPP loan
details (loan amounts, dates, lender, forgiveness, business type...) and save
them to the Supabase table ppp_loan_matches (one row per business).
Then rebuild Al's file from every matched lead:
  desmoove-leads/PPP Loan Details/PPP Loan Details - Flexible Resources.csv  (always current)
  desmoove-leads/PPP Loan Details/ppp_loan_details_<date>.csv                (dated copy)

Runs after every daily agent run, and by hand from "PPP loan details" (FULL=1 redoes every lead).
The SBA files are downloaded once and kept in PPP_CACHE_DIR (GitHub cache "ppp-full-v1").

Matching uses the same rule as the daily agent: business name + ZIP,
then business name + city + state. If a business took more than one PPP
loan (first and second draw), all its loans are kept.
"""
import io
import json
import os
import sys
import time
from datetime import datetime, timezone
from urllib.parse import quote

import pandas as pd
import requests

sys.path.insert(0, os.path.dirname(__file__))
import ppp_match  # noqa: E402

SUPABASE_URL = os.environ.get("SUPABASE_URL", "https://iavfgjoosstqpuppwlrc.supabase.co").rstrip("/")
KEY = os.environ.get("SUPABASE_SECRET_KEY", "").strip()
BUCKET = os.environ.get("LEADS_BUCKET", "desmoove-leads")
CACHE = os.environ.get("PPP_CACHE_DIR", "ppp_cache")
FULL = os.environ.get("FULL", "") == "1"
PPP_PARQUET = os.path.join(CACHE, "ppp_full.parquet")
PPP_BASE = "https://data.sba.gov/sites/default/files/distribution/SBA-OCA-2022-07-001/"
PPP_FILES = ["public_150k_plus_240930.csv"] + [f"public_up_to_150k_{i}_240930.csv" for i in range(1, 13)]

# SBA columns kept (demographic columns like race, gender and veteran are left out on purpose)
KEEP = ["LoanNumber", "DateApproved", "BorrowerName", "BorrowerAddress", "BorrowerCity", "BorrowerState",
        "BorrowerZip", "LoanStatus", "LoanStatusDate", "Term", "InitialApprovalAmount", "CurrentApprovalAmount",
        "UndisbursedAmount", "FranchiseName", "ServicingLenderName", "OriginatingLender", "BusinessAgeDescription",
        "ProjectCountyName", "JobsReported", "NAICSCode", "BusinessType", "NonProfit", "PAYROLL_PROCEED",
        "ForgivenessAmount", "ForgivenessDate", "ProcessingMethod", "RuralUrbanIndicator"]


def log(*a):
    print(datetime.now().strftime("%H:%M:%S"), *a, flush=True)


S = requests.Session()
S.headers.update({"apikey": KEY})
if KEY.startswith("eyJ"):
    S.headers["Authorization"] = f"Bearer {KEY}"


def call(method, url, **kw):
    for attempt in range(6):
        try:
            r = S.request(method, url, timeout=180, **kw)
        except requests.RequestException:
            if attempt == 5:
                raise
            time.sleep(3 * (attempt + 1))
            continue
        if (r.status_code >= 500 or r.status_code == 429) and attempt < 5:
            time.sleep(3 * (attempt + 1))
            continue
        if r.status_code >= 400:
            raise RuntimeError(f"{method} {url} failed ({r.status_code}): {r.text[:400]}")
        return r


LEAD_COLS = ("id,name,street,state,city,city_key,zip,phone,website,email,contact_name,contact_title,contact_phone,"
             "contact_email,other_contacts,industry,ppp_jobs")


def fetch_all(table, params):
    out, off = [], 0
    while True:
        rows = call("GET", f"{SUPABASE_URL}/rest/v1/{table}",
                    params=dict(params, limit=1000, offset=off)).json()
        out += rows
        if len(rows) < 1000:
            return out
        off += 1000


def matched_leads():
    leads = pd.DataFrame(fetch_all("businesses", {"select": LEAD_COLS, "ppp_jobs": "not.is.null", "order": "id"}))
    if leads.empty or FULL:
        return leads
    done = {r["business_id"] for r in fetch_all("ppp_loan_matches", {"select": "business_id", "order": "business_id"})}
    return leads[~leads["id"].isin(done)]


def build_ppp_parquet():
    """Every PPP loan in the country (KEEP columns + match keys), downloaded once and cached."""
    import pyarrow as pa
    import pyarrow.parquet as pq
    os.makedirs(CACHE, exist_ok=True)
    cols = KEEP + ["norm", "zip5", "city_l"]
    schema = pa.schema([(c, pa.string()) for c in cols])
    writer = pq.ParquetWriter(PPP_PARQUET + ".tmp", schema)
    tmp = os.path.join(CACHE, "ppp_full_tmp.csv")
    for i, name in enumerate(PPP_FILES, 1):
        with requests.get(PPP_BASE + name, stream=True, timeout=900) as r:
            r.raise_for_status()
            with open(tmp, "wb") as f:
                for chunk in r.iter_content(1 << 22):
                    f.write(chunk)
        for ch in pd.read_csv(tmp, dtype=str, usecols=lambda c: c in KEEP, chunksize=500_000,
                              low_memory=False, encoding="latin-1"):
            ch = ch.reindex(columns=KEEP)
            ch["norm"] = ch["BorrowerName"].map(ppp_match.norm_name)
            ch["zip5"] = ch["BorrowerZip"].fillna("").map(ppp_match.zip5)
            ch["city_l"] = ch["BorrowerCity"].fillna("").map(lambda s: " ".join(s.split()).lower())
            ch = ch[ch["norm"] != ""]
            writer.write_table(pa.Table.from_pandas(ch[cols], schema=schema, preserve_index=False))
        os.remove(tmp)
        log(f"PPP file {i}/{len(PPP_FILES)} done")
    writer.close()
    os.replace(PPP_PARQUET + ".tmp", PPP_PARQUET)


def load_ppp(states, names):
    if not os.path.exists(PPP_PARQUET):
        build_ppp_parquet()
    df = pd.read_parquet(PPP_PARQUET, filters=[("BorrowerState", "in", sorted(states))])
    return df[df["norm"].isin(names)]


def num(x):
    try:
        return float(x)
    except (TypeError, ValueError):
        return None


def iso(d):
    try:
        return datetime.strptime(str(d), "%m/%d/%Y").date().isoformat()
    except ValueError:
        return None


def main():
    if not KEY:
        sys.exit("SUPABASE_SECRET_KEY is missing")
    leads = matched_leads()
    log(f"{len(leads)} PPP-matched leads need loan details" + (" (FULL redo)" if FULL else ""))
    if leads.empty:
        write_file()
        return
    names = {ppp_match.norm_name(n) for n in leads["name"]} - {""}
    ppp = load_ppp(set(leads["state"].dropna()), names)
    log(f"{len(ppp)} PPP loans in those states")
    by_zip = {k: g for k, g in ppp[ppp["zip5"] != ""].groupby(["norm", "zip5"])}
    by_city = {k: g for k, g in ppp.groupby(["norm", "city_l", "BorrowerState"])}

    rows = []
    for r in leads.itertuples():
        nm = ppp_match.norm_name(r.name)
        loans, how = None, ""
        z = ppp_match.zip5(r.zip or "")
        if nm and z and (nm, z) in by_zip:
            loans, how = by_zip[(nm, z)], "name + ZIP"
        elif nm and (nm, r.city_key or "", r.state) in by_city:
            loans, how = by_city[(nm, r.city_key or "", r.state)], "name + city"
        if loans is None:
            continue
        loans = loans.drop_duplicates("LoanNumber").copy()
        loans["amt"] = loans["CurrentApprovalAmount"].map(num)
        loans["d"] = loans["DateApproved"].map(iso)
        loans = loans.sort_values("d")
        big = loans.sort_values("amt", ascending=False).iloc[0]
        lenders = "; ".join(dict.fromkeys(loans["ServicingLenderName"].dropna()))
        fdates = [iso(x) for x in loans["ForgivenessDate"].dropna()]
        rec = {
            "business_id": int(r.id), "ppp_borrower_name": big["BorrowerName"],
            "ppp_address": f'{big["BorrowerAddress"]}, {big["BorrowerCity"]}, {big["BorrowerState"]} {big["BorrowerZip"]}',
            "loan_count": len(loans), "total_loan_amount": round(sum(a or 0 for a in loans["amt"]), 2),
            "largest_loan_amount": big["amt"],
            "forgiven_amount": round(sum(num(x) or 0 for x in loans["ForgivenessAmount"]), 2),
            "first_loan_date": loans["d"].iloc[0], "last_loan_date": loans["d"].iloc[-1],
            "lenders": lenders, "jobs_reported": int(num(big["JobsReported"]) or 0),
            "naics": big["NAICSCode"], "business_type": big["BusinessType"],
            "business_age": big["BusinessAgeDescription"], "franchise_name": big["FranchiseName"],
            "county": big["ProjectCountyName"], "loan_status": big["LoanStatus"],
            "forgiveness_date": max([d for d in fdates if d], default=None),
            "payroll_amount": round(sum(num(x) or 0 for x in loans["PAYROLL_PROCEED"]), 2),
            "matched_on": how, "updated_at": datetime.now(timezone.utc).isoformat(),
            "loans": json.loads(loans[KEEP].to_json(orient="records")),
        }
        rec = {k: (None if isinstance(v, float) and v != v else v) for k, v in rec.items()}
        rows.append(rec)

    log(f"{len(rows)} leads matched to full PPP loan details")
    for i in range(0, len(rows), 500):
        call("POST", f"{SUPABASE_URL}/rest/v1/ppp_loan_matches", params={"on_conflict": "business_id"},
             json=rows[i:i + 500],
             headers={"Prefer": "resolution=merge-duplicates,return=minimal", "Content-Type": "application/json"})
    write_file()


def write_file():
    """Al's spreadsheet: every lead with PPP loan details, rebuilt from the database."""
    recs = fetch_all("businesses", {"select": LEAD_COLS + ",ppp_loan_matches!inner(*)", "order": "id"})
    sent = {r["business_id"] for r in fetch_all("deliveries", {"select": "business_id",
                                                               "client": "eq.Flexible Resources",
                                                               "order": "id"})}
    sheet = []
    for b in recs:
        m = b["ppp_loan_matches"]
        m = m[0] if isinstance(m, list) else m
        sheet.append({
            "Business": b["name"], "Total Loan Amount": m["total_loan_amount"], "Phone": b["phone"], "Website": b["website"], "Email": b["email"],
            "Decision Maker": b["contact_name"], "Title": b["contact_title"],
            "Decision Maker Phone": b["contact_phone"], "Decision Maker Email": b["contact_email"],
            "Other Contacts": b["other_contacts"], "Industry": b["industry"],
            "Address": b["street"], "City": b["city"], "State": b["state"], "ZIP": b["zip"],
            "PPP Name": m["ppp_borrower_name"], "PPP Address": m["ppp_address"],
            "Employees (PPP)": m["jobs_reported"], "PPP Loans": m["loan_count"],
            "Largest Loan": m["largest_loan_amount"],
            "First Loan Date": m["first_loan_date"], "Last Loan Date": m["last_loan_date"],
            "Payroll Amount": m["payroll_amount"], "Forgiven Amount": m["forgiven_amount"],
            "Forgiveness Date": m["forgiveness_date"], "Loan Status": m["loan_status"],
            "Lender": m["lenders"], "Business Type": m["business_type"], "Business Age": m["business_age"],
            "Franchise": m["franchise_name"], "County": m["county"], "NAICS": m["naics"],
            "Already Sent to Flexible Resources": "Yes" if b["id"] in sent else "No",
            "Matched On": m["matched_on"],
        })
    buf = io.StringIO()
    pd.DataFrame(sheet).to_csv(buf, index=False)
    data = buf.getvalue().encode("utf-8")
    for path in ("PPP Loan Details/PPP Loan Details - Flexible Resources.csv",
                 f"PPP Loan Details/ppp_loan_details_{datetime.now().date().isoformat()}.csv"):
        call("POST", f"{SUPABASE_URL}/storage/v1/object/{BUCKET}/{quote(path)}", data=data,
             headers={"Content-Type": "text/csv; charset=utf-8", "x-upsert": "true", "cache-control": "no-cache"})
    log(f"Al's file updated: {len(sheet)} businesses with PPP loan details")

if __name__ == "__main__":
    main()

#!/usr/bin/env python3
"""
ppp_loan_export.py - one-off job, separate from the daily agent.

For every lead in `businesses` that already matched an SBA PPP record
(ppp_jobs is filled in), look up the full PPP loan details (loan amounts,
dates, lender, forgiveness, business type...) and save them to:
  - Supabase table  ppp_loan_matches   (one row per business)
  - Supabase Storage desmoove-leads/PPP Loan Details/ppp_loan_details_<date>.csv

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
CACHE = os.environ.get("CACHE_DIR", "cache")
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


def matched_leads():
    out, off = [], 0
    cols = ("id,name,state,city,city_key,zip,phone,website,email,contact_name,contact_title,contact_phone,"
            "contact_email,other_contacts,industry,ppp_jobs")
    while True:
        rows = call("GET", f"{SUPABASE_URL}/rest/v1/businesses",
                    params={"select": cols, "ppp_jobs": "not.is.null", "order": "id",
                            "limit": 1000, "offset": off}).json()
        out += rows
        if len(rows) < 1000:
            return pd.DataFrame(out)
        off += 1000


def load_ppp(states):
    os.makedirs(CACHE, exist_ok=True)
    parts = []
    for i, name in enumerate(PPP_FILES, 1):
        tmp = os.path.join(CACHE, "ppp_full_tmp.csv")
        with requests.get(PPP_BASE + name, stream=True, timeout=900) as r:
            r.raise_for_status()
            with open(tmp, "wb") as f:
                for chunk in r.iter_content(1 << 22):
                    f.write(chunk)
        for ch in pd.read_csv(tmp, dtype=str, usecols=lambda c: c in KEEP, chunksize=500_000,
                              low_memory=False, encoding="latin-1"):
            ch = ch[ch["BorrowerState"].isin(states)]
            if len(ch):
                parts.append(ch.reindex(columns=KEEP))
        os.remove(tmp)
        log(f"PPP file {i}/{len(PPP_FILES)} done")
    df = pd.concat(parts, ignore_index=True)
    df["norm"] = df["BorrowerName"].map(ppp_match.norm_name)
    df["zip5"] = df["BorrowerZip"].fillna("").map(ppp_match.zip5)
    df["city_l"] = df["BorrowerCity"].fillna("").map(lambda s: " ".join(s.split()).lower())
    return df[df["norm"] != ""]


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
    log(f"{len(leads)} leads already matched to PPP")
    if leads.empty:
        return
    ppp = load_ppp(set(leads["state"].dropna()))
    log(f"{len(ppp)} PPP loans in those states")
    by_zip = {k: g for k, g in ppp[ppp["zip5"] != ""].groupby(["norm", "zip5"])}
    by_city = {k: g for k, g in ppp.groupby(["norm", "city_l", "BorrowerState"])}

    rows, sheet = [], []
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
        sheet.append({
            "Business": r.name, "Phone": r.phone, "Website": r.website, "Email": r.email,
            "Decision Maker": r.contact_name, "Title": r.contact_title, "Decision Maker Phone": r.contact_phone,
            "Decision Maker Email": r.contact_email, "Other Contacts": r.other_contacts, "Industry": r.industry,
            "City": r.city, "State": r.state, "ZIP": r.zip,
            "PPP Name": rec["ppp_borrower_name"], "PPP Address": rec["ppp_address"],
            "Employees (PPP)": rec["jobs_reported"], "PPP Loans": rec["loan_count"],
            "Total Loan Amount": rec["total_loan_amount"], "Largest Loan": rec["largest_loan_amount"],
            "First Loan Date": rec["first_loan_date"], "Last Loan Date": rec["last_loan_date"],
            "Payroll Amount": rec["payroll_amount"], "Forgiven Amount": rec["forgiven_amount"],
            "Forgiveness Date": rec["forgiveness_date"], "Loan Status": rec["loan_status"],
            "Lender": lenders, "Business Type": rec["business_type"], "Business Age": rec["business_age"],
            "Franchise": rec["franchise_name"], "County": rec["county"], "NAICS": rec["naics"],
            "Matched On": how,
        })

    log(f"{len(rows)} leads matched to full PPP loan details")
    for i in range(0, len(rows), 500):
        call("POST", f"{SUPABASE_URL}/rest/v1/ppp_loan_matches", params={"on_conflict": "business_id"},
             json=rows[i:i + 500],
             headers={"Prefer": "resolution=merge-duplicates,return=minimal", "Content-Type": "application/json"})
    buf = io.StringIO()
    pd.DataFrame(sheet).to_csv(buf, index=False)
    path = f"PPP Loan Details/ppp_loan_details_{datetime.now().date().isoformat()}.csv"
    call("POST", f"{SUPABASE_URL}/storage/v1/object/{BUCKET}/{quote(path)}", data=buf.getvalue().encode("utf-8"),
         headers={"Content-Type": "text/csv; charset=utf-8", "x-upsert": "true"})
    log(f"Saved table ppp_loan_matches and file {BUCKET}/{path}")


if __name__ == "__main__":
    main()

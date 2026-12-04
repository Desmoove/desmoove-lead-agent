#!/usr/bin/env python3
"""
ppp_match.py - Add employee-count signals to your lead pool using the free
SBA Paycheck Protection Program (PPP) loan data.

The PPP file lists businesses with the number of jobs they reported in
2020-2021. It is OLD data and only covers businesses that took a PPP loan, so
treat it as a size signal, not proof. It has no phone, email or website, which
is why we match it against your existing lead pool.

Setup (once):
    pip install pandas

Get the data (free): data.sba.gov/dataset/ppp-foia
    Download  public_150k_plus_240930.csv  (businesses with larger payrolls,
    so most 20+ employee companies are in this one file).

Usage:
    python ppp_match.py --pool leads_pool.csv --ppp public_150k_plus_240930.csv
    python ppp_match.py --pool leads_pool.csv --ppp public_150k_plus_240930.csv \
        --export-ppp ppp_qualified.csv

Output:
    leads_with_size.csv   your pool plus: ppp_jobs, ppp_naics, size_threshold, meets_size
    ppp_qualified.csv     (optional) every PPP business in CA/NV/MI/FL/TX that meets
                          the size bar, even if it is not in your pool yet

Size bars used (adjust below if the client says otherwise):
    law firms (NAICS 5411)                       10+ jobs
    accounting (5412), finance/insurance (52),
    medical (62)                                 15+ jobs
    everything else                              20+ jobs

meets_size values:  yes = matched and at or above the bar
                    no  = matched but below the bar
                    unknown = no PPP match (not proof either way)
"""
import argparse
import re
import sys

import pandas as pd

STATES = {"CA", "NV", "MI", "FL", "TX"}

NAME_NOISE = {
    "inc", "incorporated", "llc", "corp", "corporation", "co", "company", "ltd",
    "pllc", "pc", "pa", "llp", "lp", "the", "limited", "plc", "dba",
}


def norm_name(s):
    if not isinstance(s, str):
        return ""
    s = s.lower().replace("&", " and ")
    s = re.sub(r"(?<=\w)\.(?=\w)", "", s)  # L.L.C. -> llc, P.C. -> pc
    s = re.sub(r"[^a-z0-9 ]+", " ", s)
    tokens = [t for t in s.split() if t not in NAME_NOISE]
    return " ".join(tokens)


def zip5(z):
    if not isinstance(z, str):
        return ""
    m = re.match(r"\s*(\d{5})", z)
    return m.group(1) if m else ""


def threshold_for(naics):
    n = str(naics or "")
    if n.startswith("5411"):
        return 10
    if n.startswith("5412") or n.startswith("52") or n.startswith("62"):
        return 15
    return 20


def load_ppp(path):
    wanted = {
        "BorrowerName", "BorrowerAddress", "BorrowerCity", "BorrowerState",
        "BorrowerZip", "JobsReported", "NAICSCode",
    }
    df = pd.read_csv(path, dtype=str, usecols=lambda c: c in wanted, low_memory=False)
    missing = {"BorrowerName", "BorrowerState", "JobsReported"} - set(df.columns)
    if missing:
        sys.exit(f"The PPP file is missing columns {missing}. Columns found: {list(df.columns)}")
    df = df[df["BorrowerState"].isin(STATES)].copy()
    df["jobs"] = pd.to_numeric(df["JobsReported"], errors="coerce")
    df = df.dropna(subset=["jobs"])
    df["norm"] = df["BorrowerName"].map(norm_name)
    df["zip5"] = df.get("BorrowerZip", pd.Series("", index=df.index)).map(zip5)
    df["city_l"] = df.get("BorrowerCity", pd.Series("", index=df.index)).fillna("").str.lower().str.strip()
    df["naics"] = df.get("NAICSCode", pd.Series("", index=df.index)).fillna("")
    df = df[df["norm"] != ""]
    return df


def build_lookups(ppp):
    by_zip, by_city = {}, {}
    # keep the largest job count if the same business appears more than once
    for r in ppp.sort_values("jobs").itertuples():
        if r.zip5:
            by_zip[(r.norm, r.zip5)] = (r.jobs, r.naics)
        by_city[(r.norm, r.city_l, r.BorrowerState)] = (r.jobs, r.naics)
    return by_zip, by_city


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--pool", default="leads_pool.csv")
    ap.add_argument("--ppp", required=True)
    ap.add_argument("--out", default="leads_with_size.csv")
    ap.add_argument("--export-ppp", default="")
    args = ap.parse_args()

    print("Loading PPP file (this can take a minute)...")
    ppp = load_ppp(args.ppp)
    print(f"  {len(ppp)} PPP businesses in {', '.join(sorted(STATES))}")
    by_zip, by_city = build_lookups(ppp)

    pool = pd.read_csv(args.pool, dtype=str)
    jobs_col, naics_col = [], []
    for r in pool.itertuples():
        key_name = norm_name(r.name)
        hit = None
        if key_name:
            z = zip5(getattr(r, "zip", ""))
            if z:
                hit = by_zip.get((key_name, z))
            if hit is None:
                city = str(getattr(r, "city", "") or "").lower().strip()
                hit = by_city.get((key_name, city, r.state))
        jobs_col.append(hit[0] if hit else None)
        naics_col.append(hit[1] if hit else "")
    pool["ppp_jobs"] = jobs_col
    pool["ppp_naics"] = naics_col
    pool["size_threshold"] = [threshold_for(n) if j is not None and j == j else None
                              for j, n in zip(jobs_col, naics_col)]

    def verdict(row):
        j = row["ppp_jobs"]
        if j is None or j != j:
            return "unknown"
        return "yes" if j >= row["size_threshold"] else "no"

    pool["meets_size"] = pool.apply(verdict, axis=1)
    pool.to_csv(args.out, index=False)

    print("\nResults by state (total / matched to PPP / meets size bar):")
    for st, g in pool.groupby("state"):
        matched = (g["meets_size"] != "unknown").sum()
        yes = (g["meets_size"] == "yes").sum()
        print(f"  {st}: {len(g)} / {matched} / {yes}")
    print(f"\nTotal meeting the size bar: {(pool['meets_size'] == 'yes').sum()}")
    print(f"Wrote {args.out}")

    if args.export_ppp:
        ppp["bar"] = ppp["naics"].map(threshold_for)
        q = ppp[ppp["jobs"] >= ppp["bar"]]
        cols = ["BorrowerName", "BorrowerAddress", "BorrowerCity", "BorrowerState",
                "BorrowerZip", "jobs", "naics"]
        q[[c for c in cols if c in q.columns]].to_csv(args.export_ppp, index=False)
        print(f"Wrote {len(q)} PPP businesses meeting the bar to {args.export_ppp}")


if __name__ == "__main__":
    main()

"""Desmoove lead folders.

Runs right after the daily lead agent (GitHub Actions) and writes CSV files into the
Supabase Storage bucket "desmoove-leads" (Supabase > Storage):

  Master/                       every lead ever added, with Date Added, GHL and client dates
  States/<State>/<City>.csv     each city's leads, under its state
  GHL Exports/GHL Upload <date>.csv
                                a new file after every run with only the leads that have
                                not been in a GHL file before (ready to import into GHL)
  Clients/Flexible Resources/   "Flexible Resources - All Leads Sent.csv" (the client's master sheet)
                                and New Leads/New Leads <date>.csv with only that day's new leads.
                                Only leads with a phone number; no lead or phone number twice.
  Needs Phone Number/           leads with no phone number, to look up by hand

Only files whose contents changed are uploaded again.
"""
import csv, hashlib, io, os, re, sys, time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from urllib.parse import quote
from zoneinfo import ZoneInfo

import requests

SUPABASE_URL = os.environ.get("SUPABASE_URL", "https://iavfgjoosstqpuppwlrc.supabase.co").rstrip("/")
SUPABASE_KEY = os.environ.get("SUPABASE_SECRET_KEY", "").strip()
BUCKET = os.environ.get("LEADS_BUCKET", "desmoove-leads")
CLIENT = "Flexible Resources"
ROWS_PER_FILE = 75_000                     # big lists are split into parts so each file stays small
TODAY = datetime.now(ZoneInfo("America/New_York")).date().isoformat()

STATE_NAMES = {
    "AL": "Alabama", "AK": "Alaska", "AZ": "Arizona", "AR": "Arkansas", "CA": "California", "CO": "Colorado",
    "CT": "Connecticut", "DE": "Delaware", "DC": "District of Columbia", "FL": "Florida", "GA": "Georgia",
    "HI": "Hawaii", "ID": "Idaho", "IL": "Illinois", "IN": "Indiana", "IA": "Iowa", "KS": "Kansas",
    "KY": "Kentucky", "LA": "Louisiana", "ME": "Maine", "MD": "Maryland", "MA": "Massachusetts",
    "MI": "Michigan", "MN": "Minnesota", "MS": "Mississippi", "MO": "Missouri", "MT": "Montana",
    "NE": "Nebraska", "NV": "Nevada", "NH": "New Hampshire", "NJ": "New Jersey", "NM": "New Mexico",
    "NY": "New York", "NC": "North Carolina", "ND": "North Dakota", "OH": "Ohio", "OK": "Oklahoma",
    "OR": "Oregon", "PA": "Pennsylvania", "RI": "Rhode Island", "SC": "South Carolina", "SD": "South Dakota",
    "TN": "Tennessee", "TX": "Texas", "UT": "Utah", "VT": "Vermont", "VA": "Virginia", "WA": "Washington",
    "WV": "West Virginia", "WI": "Wisconsin", "WY": "Wyoming",
}

# column in master_leads -> heading in the CSV files
LEAD_COLS = [
    ("id", "Lead ID"), ("date_added", "Date Added"), ("name", "Business Name"),
    ("contact_name", "Contact Name"), ("contact_title", "Contact Title"), ("phone", "Phone"),
    ("email", "Email"), ("contact_phone", "Contact Phone"), ("contact_email", "Contact Email"),
    ("website", "Website"), ("street", "Street"), ("city", "City"), ("state", "State"), ("zip", "Zip"),
    ("industry", "Industry"), ("category", "Category"), ("tier", "Tier"), ("ppp_jobs", "Employees (PPP)"),
    ("needs_phone", "Needs Phone Number"), ("sent_to_flexible_resources", "Sent to Flexible Resources"),
    ("exported_to_ghl", "Exported to GHL"), ("ghl_file", "GHL File"),
    ("excluded_reason", "Not for Client Orders (reason)"),
]

# what the client sees: contact details only (no internal columns)
CLIENT_COLS = [
    ("id", "Lead ID"), ("sent_to_flexible_resources", "Date Sent"), ("name", "Business Name"),
    ("contact_name", "Contact Name"), ("contact_title", "Contact Title"), ("phone", "Phone"),
    ("email", "Email"), ("contact_phone", "Contact Phone"), ("contact_email", "Contact Email"),
    ("website", "Website"), ("street", "Street"), ("city", "City"), ("state", "State"), ("zip", "Zip"),
    ("industry", "Industry"), ("category", "Category"), ("ppp_jobs", "Employees (PPP)"),
]

def log(*a):
    print(datetime.now().strftime("%H:%M:%S"), *a, flush=True)

session = requests.Session()
session.headers.update({"apikey": SUPABASE_KEY})
if SUPABASE_KEY.startswith("eyJ"):
    session.headers["Authorization"] = f"Bearer {SUPABASE_KEY}"

def call(method, url, **kw):
    for attempt in range(6):
        try:
            r = session.request(method, url, timeout=180, **kw)
        except requests.RequestException:
            if attempt == 5: raise
            time.sleep(3 * (attempt + 1)); continue
        if (r.status_code >= 500 or r.status_code == 429) and attempt < 5:
            time.sleep(3 * (attempt + 1)); continue
        if r.status_code >= 400:
            raise RuntimeError(f"{method} {url.split('?')[0]} failed ({r.status_code}): {r.text[:300]}")
        return r

def rest(table):
    return f"{SUPABASE_URL}/rest/v1/{table}"

def select_all(table, params=None, page=1000, order="id"):
    out, off = [], 0
    params = dict(params or {}, order=order)
    while True:
        rows = call("GET", rest(table), params=dict(params, limit=page, offset=off)).json()
        out += rows
        if len(rows) < page:
            return out
        off += page

def rpc(name, **args):
    return call("POST", rest(f"rpc/{name}"), json=args).json()

# ---------------- files ----------------
def safe(name):
    """Storage paths allow only plain characters."""
    name = re.sub(r"[^A-Za-z0-9 _.,'()&+=@;:$!-]", "", (name or "").strip()).strip(" .")
    return name or "Unknown"

def to_csv(header, rows):
    buf = io.StringIO()
    w = csv.writer(buf, lineterminator="\r\n")
    w.writerow(header)
    w.writerows(rows)
    return ("﻿" + buf.getvalue()).encode("utf-8")       # the BOM makes Excel read it correctly

def lead_rows(leads, cols=LEAD_COLS):
    return [["" if r.get(c) is None else r.get(c) for c, _ in cols] for r in leads]

def add_file(files, path_base, header, rows):
    """Add one file, or numbered parts if the list is very long."""
    if len(rows) <= ROWS_PER_FILE:
        files[f"{path_base}.csv"] = (header, rows)
        return
    for i in range(0, len(rows), ROWS_PER_FILE):
        files[f"{path_base} - part {i // ROWS_PER_FILE + 1}.csv"] = (header, rows[i:i + ROWS_PER_FILE])

def upload(path, data):
    call("POST", f"{SUPABASE_URL}/storage/v1/object/{BUCKET}/{quote(path)}", data=data,
         headers={"Content-Type": "text/csv; charset=utf-8", "x-upsert": "true", "cache-control": "no-cache"})

def main():
    if not SUPABASE_KEY:
        sys.exit("SUPABASE_SECRET_KEY is missing")
    started = time.time()

    # 1. new leads go to Flexible Resources (never twice) and into today's GHL file
    sent = rpc("send_new_leads_to_flexible_resources", d=TODAY)
    log(f"Sent {sent:,} new leads to {CLIENT}")
    ghl_file = rpc("ghl_mark_new_export", d=TODAY)
    log(f"New GHL file: {ghl_file}" if ghl_file else "No new leads for GHL today")

    # 2. read everything
    leads = select_all("master_leads")
    for r in leads:
        r["needs_phone"] = "yes" if not (r.get("phone") or "").strip() else "no"
    log(f"{len(leads):,} leads in the master log")
    header = [h for _, h in LEAD_COLS]

    files = {}
    add_file(files, "Master/All Leads - Master Log", header, lead_rows(leads))

    by_city = defaultdict(list)
    for r in leads:
        state = STATE_NAMES.get((r.get("state") or "").strip().upper(), safe(r.get("state")))
        city = re.sub(r"\s+", " ", (r.get("city") or "").strip()).title() or "(No City Listed)"
        by_city[(safe(state), safe(city))].append(r)
    for (state, city), rows in by_city.items():
        add_file(files, f"States/{state}/{city}", header, lead_rows(rows))

    add_file(files, "Needs Phone Number/Leads Needing a Phone Number", header,
             lead_rows([r for r in leads if r["needs_phone"] == "yes"]))

    # client folder: one master sheet of everything sent, plus a small file per day with only that day's
    # new leads. Only leads with a phone number, and each phone number only once.
    sent_rows, seen_phones = [], set()
    for r in sorted((r for r in leads if r.get("sent_to_flexible_resources") and r["needs_phone"] == "no"),
                    key=lambda r: (r["sent_to_flexible_resources"], r["id"])):
        digits = re.sub(r"\D", "", r["phone"])
        if digits not in seen_phones:
            seen_phones.add(digits)
            sent_rows.append(r)
    client_header = [h for _, h in CLIENT_COLS]
    add_file(files, f"Clients/{CLIENT}/{CLIENT} - All Leads Sent", client_header,
             lead_rows(sent_rows, CLIENT_COLS))
    by_day = defaultdict(list)
    for r in sent_rows:
        by_day[r["sent_to_flexible_resources"]].append(r)
    for day, rows in by_day.items():
        add_file(files, f"Clients/{CLIENT}/New Leads/New Leads {day}", client_header, lead_rows(rows, CLIENT_COLS))

    ghl = select_all("ghl_export_files")
    by_file = defaultdict(list)
    for r in ghl:
        by_file[r["file_name"]].append(r)
    for name, rows in by_file.items():
        cols = [k for k in rows[0] if k not in ("id", "file_name", "exported_on")]
        add_file(files, f"GHL Exports/{safe(name)}", cols, [[("" if r[k] is None else r[k]) for k in cols] for r in rows])

    # 3. upload only what changed
    known = {f["path"]: f["content_hash"] for f in
             select_all("lead_files", {"select": "path,content_hash"}, order="path")}
    todo = []
    for path, (head, rows) in files.items():
        data = to_csv(head, rows)
        digest = hashlib.md5(data).hexdigest()
        if known.get(path) != digest:
            todo.append((path, data, digest, len(rows)))
    log(f"{len(files):,} files in total, {len(todo):,} new or changed - uploading")

    done = []
    def push(item):
        upload(item[0], item[1])
        return item
    with ThreadPoolExecutor(max_workers=8) as ex:
        for i, item in enumerate(ex.map(push, todo), 1):
            done.append({"path": item[0], "content_hash": item[2], "rows": item[3],
                         "updated_at": datetime.utcnow().isoformat() + "Z"})
            if i % 250 == 0:
                log(f"  {i:,}/{len(todo):,} uploaded")
    for i in range(0, len(done), 500):
        call("POST", rest("lead_files"), params={"on_conflict": "path"}, json=done[i:i + 500],
             headers={"Prefer": "resolution=merge-duplicates,return=minimal"})

    # 4. remove files that no longer belong (e.g. a renamed file), so the folders stay clean
    stale = sorted(p for p in known if p not in files) if leads else []
    if stale:
        log(f"Removing {len(stale)} old files: " + ", ".join(stale[:5]) + (" ..." if len(stale) > 5 else ""))
        for i in range(0, len(stale), 100):
            call("DELETE", f"{SUPABASE_URL}/storage/v1/object/{BUCKET}", json={"prefixes": stale[i:i + 100]})
        for p in stale:
            call("DELETE", rest("lead_files"), params={"path": f"eq.{p}"}, headers={"Prefer": "return=minimal"})
    log(f"DONE in {(time.time() - started) / 60:.1f} min")

if __name__ == "__main__":
    main()

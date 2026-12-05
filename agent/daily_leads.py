"""Desmoove daily lead agent.

Runs once a day (GitHub Actions) and works strictly CITY BY CITY:
  1. takes the current state (Michigan first, then the next state in agent_progress.sort_order),
  2. the first time it reaches a state, lists that state's cities biggest to smallest
     (U.S. Census population) and saves the list in agent_city_progress,
  3. works on ONE city at a time, every industry (all 23) in that city,
  4. skips anything already in Supabase,
  5. checks each company website for the owner / decision-maker and emails,
  6. matches SBA PPP records for an employee count,
  7. saves the leads to businesses, records the city's finished industries,
     and logs the run in agent_runs.

DAILY_TARGET leads per run. If the city runs out mid-run, the agent carries on with the
next city (and, after a state's last city, the next state) until the target is reached.
A city is finished when every one of the 23 industries has nothing new left in it.

Settings come from environment variables (see the workflow file).
"""
import os, re, sys, glob, json, time
from collections import Counter
from datetime import date, datetime, timezone
from concurrent.futures import ThreadPoolExecutor, as_completed

import duckdb, pandas as pd, requests

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import contact_scrape, ppp_match
from states import BBOX

# ---------------- settings ----------------
SUPABASE_URL   = os.environ.get("SUPABASE_URL", "https://iavfgjoosstqpuppwlrc.supabase.co").rstrip("/")
SUPABASE_KEY   = os.environ.get("SUPABASE_SECRET_KEY", "").strip()
DAILY_TARGET   = int(os.environ.get("DAILY_TARGET", "1000"))
MIN_CONF       = float(os.environ.get("MIN_CONFIDENCE", "0.6"))
WORKERS        = int(os.environ.get("SCRAPE_WORKERS", "32"))
CACHE          = os.environ.get("CACHE_DIR", "cache")
TIME_BUDGET    = int(os.environ.get("TIME_BUDGET_MIN", "150")) * 60
DRY_RUN        = os.environ.get("DRY_RUN", "") == "1"         # do everything but don't write to Supabase
ONLY_STATE     = os.environ.get("ONLY_STATE", "").upper()     # testing: force one state
MIN_EMPLOYEES  = 3

SKIP_KINDS = (r"atm|park|historic_site|landmark|monument|government|"
              r"cemetery|bus_stop|parking|public_toilet|playground|beach|trail|lake|river|mountain")

INDUSTRY_RULES = [
    (r"attorney|law_firm|lawyer|legal", "Law"),
    (r"employment_agenc|staffing|recruit|temp_agency|employment_service", "Staffing"),
    (r"human_resource|payroll|professional_employer", "HR & Payroll"),
    (r"accountant|accounting|tax_|bookkeep|cpa", "Accounting & Tax"),
    (r"veterinar|animal|pet_", "Veterinary & Pet Care"),
    (r"dental|dentist|orthodont|health|clinic|medical|doctor|physician|hospital|chiropract|therap|diagnostic|"
     r"mental|optometr|pharmac|wellness|medicine", "Healthcare & Dental"),
    (r"insurance", "Insurance"),
    (r"financial|bank|credit_union|mortgage|invest|loan", "Financial Services"),
    (r"real_estate|property_manage", "Real Estate"),
    (r"automotive|auto_|car_|tire|motorcycle|truck", "Automotive"),
    (r"restaurant|eatery|cafe|coffee|bar$|^bar|bakery|food|catering|pizza|deli", "Food & Dining"),
    (r"home_service|contractor|plumb|electric|roof|hvac|construction|landscap|paint|carpent|flooring|remodel|"
     r"pest|cleaning", "Trades & Construction"),
    (r"manufactur|industrial|factory|machin|fabricat", "Manufacturing & Industrial"),
    (r"childcare|child_care|daycare|preschool", "Childcare"),
    (r"logistic|shipping|freight|trucking|delivery|moving|storage", "Logistics"),
    (r"engineer|architect|survey", "Engineering & Architecture"),
    (r"beauty|salon|barber|spa|nail|tattoo|personal_or_beauty", "Beauty & Personal Care"),
    (r"fitness|gym|sport|yoga|martial", "Fitness & Recreation"),
    (r"school|education|tutor|college|training", "Education"),
    (r"hotel|lodging|motel|inn$", "Hospitality"),
    (r"religio|church|nonprofit|non_profit|charit|community", "Nonprofit & Community"),
    (r"store|shop|retail|dealer|supplier|distributor|wholesale|boutique", "Retail & Wholesale"),
    (r"marketing|advertis|print|design|media|software|it_|technology|consult", "Business Services"),
]
INDUSTRIES = list(dict.fromkeys(label for _, label in INDUSTRY_RULES))   # all 23, in a fixed order

def industry_for(category, path):
    text = f"{category or ''} {path or ''}".lower()
    for pat, label in INDUSTRY_RULES:
        if re.search(pat, text):
            return label
    return "Business Services"

def log(*a):
    print(datetime.now().strftime("%H:%M:%S"), *a, flush=True)

# ---------------- Supabase ----------------
class Supabase:
    def __init__(self, url, key):
        self.base = url + "/rest/v1"
        self.s = requests.Session()
        self.s.headers.update({"apikey": key, "Content-Type": "application/json"})
        if key.startswith("eyJ"):
            self.s.headers["Authorization"] = f"Bearer {key}"

    def req(self, method, table, params=None, json=None, headers=None):
        for attempt in range(6):
            try:
                r = self.s.request(method, f"{self.base}/{table}", params=params, json=json,
                                   headers=headers or {}, timeout=120)
            except requests.RequestException:
                if attempt == 5: raise
                time.sleep(3 * (attempt + 1)); continue
            if (r.status_code >= 500 or r.status_code == 429) and attempt < 5:
                time.sleep(3 * (attempt + 1)); continue
            break
        if r.status_code >= 400:
            raise RuntimeError(f"Supabase {method} {table} failed ({r.status_code}): {r.text[:400]}")
        return r

    def select(self, table, params=None, page=1000):
        params = dict(params or {}); params.setdefault("order", "id")
        out, off = [], 0
        while True:
            rows = self.req("GET", table, params=dict(params, limit=page, offset=off)).json()
            out += rows
            if len(rows) < page: return out
            off += page

    def insert(self, table, rows, on_conflict=None, ignore_duplicates=False, returning=False, batch=500):
        prefer = "return=" + ("representation" if returning else "minimal")
        if on_conflict:
            prefer += ",resolution=" + ("ignore-duplicates" if ignore_duplicates else "merge-duplicates")
        back = []
        for i in range(0, len(rows), batch):
            r = self.req("POST", table, params={"on_conflict": on_conflict} if on_conflict else None,
                         json=rows[i:i + batch], headers={"Prefer": prefer})
            if returning: back += r.json()
        return back

    def update(self, table, match, values):
        if DRY_RUN: return
        self.req("PATCH", table, params={k: f"eq.{v}" for k, v in match.items()}, json=values,
                 headers={"Prefer": "return=minimal"})

# ---------------- helpers ----------------
def fmt_phone(p):
    d = re.sub(r"\D", "", p or "")
    if len(d) == 11 and d.startswith("1"): d = d[1:]
    return f"({d[:3]}) {d[3:6]}-{d[6:]}" if len(d) == 10 else ""

def domain_of(u):
    m = re.match(r"\s*(?:https?://)?(?:www\.)?([^/:?#\s]+)", (u or "").lower())
    return m.group(1) if m and (u or "").strip() else ""

def _nonbiz(h):
    return bool(re.search(r"\.(org|edu|gov|mil)$", h) or re.search(r"\.(gov|mil|edu)\.[a-z]{2}$", h))

def excluded_for(web, email):
    """Kept in Desmoove's own lists, but never put in client orders."""
    dom = (email or "").strip().lower().rpartition("@")[2]
    return "org/edu/gov/mil website or email" if (_nonbiz(domain_of(web)) or _nonbiz(dom)) else ""

WEBMAIL = {"gmail.com", "yahoo.com", "hotmail.com", "aol.com", "outlook.com", "comcast.net",
           "sbcglobal.net", "msn.com", "att.net", "live.com", "icloud.com"}
GENERIC_LOCAL = {"info", "sales", "contact", "office", "hello", "support", "admin", "service", "team",
                 "frontdesk", "reception", "mail", "inquiries", "services"}

def email_type_for(e):
    e = (e or "").strip().lower()
    if "@" not in e: return ""
    local, _, dom = e.partition("@")
    if dom in WEBMAIL: return "webmail (personal-style)"
    if local in GENERIC_LOCAL: return "general company address"
    return "named / department address"

def tier_for(site, email, name):
    if not site or site == "not_checked": return ""
    ok, em, cn = site == "ok", bool((email or "").strip()), bool((name or "").strip())
    if ok and cn and em: return "A"
    if ok and em: return "B"
    if ok or em or cn: return "C"
    return "D"

# ---------------- Overture ----------------
con = duckdb.connect()
_s3 = False

def s3():
    global _s3
    if not _s3:
        con.sql("INSTALL httpfs; LOAD httpfs; SET s3_region='us-west-2';")
        _s3 = True

def latest_release():
    s3()
    rel = con.sql("""SELECT max(regexp_extract(file, 'release/([^/]+)/', 1))
                     FROM glob('s3://overturemaps-us-west-2/release/*/theme=places/type=place/*')""").fetchone()[0]
    return rel

def state_file(st, rel):
    """Download one state's businesses from Overture (once per state per release; cached between runs)."""
    os.makedirs(CACHE, exist_ok=True)
    path = os.path.join(CACHE, f"overture_{st}_{rel}.parquet")
    if os.path.exists(path):
        log(f"{st}: Overture file already cached")
        return path
    for old in glob.glob(os.path.join(CACHE, "overture_*.parquet")):   # keep the cache small
        os.remove(old)
    s3()
    x0, y0, x1, y1 = BBOX[st]
    src = f"s3://overturemaps-us-west-2/release/{rel}/theme=places/type=place/*"
    t = time.time()
    con.sql(f"""
        COPY (
          SELECT id AS overture_id, names.primary AS name, basic_category,
                 taxonomy.primary AS category, array_to_string(taxonomy.hierarchy, ' > ') AS category_path,
                 confidence, operating_status, phones, websites, emails,
                 brand.names.primary AS brand,
                 addresses[1].freeform AS street, addresses[1].locality AS city, addresses[1].postcode AS zip,
                 upper(replace(addresses[1].region, 'US-', '')) AS state,
                 (bbox.ymin + bbox.ymax) / 2 AS lat, (bbox.xmin + bbox.xmax) / 2 AS lon
          FROM read_parquet('{src}')
          WHERE bbox.xmin BETWEEN {x0} AND {x1} AND bbox.ymin BETWEEN {y0} AND {y1}
            AND addresses[1].country = 'US'
            AND upper(replace(addresses[1].region, 'US-', '')) = '{st}'
        ) TO '{path}.tmp' (FORMAT parquet)""")
    os.replace(path + ".tmp", path)
    log(f"{st}: downloaded from Overture in {time.time() - t:.0f}s")
    return path

# ---------------- SBA PPP (employee counts) ----------------
PPP_BASE = "https://data.sba.gov/sites/default/files/distribution/SBA-OCA-2022-07-001/"
PPP_FILES = ["public_150k_plus_240930.csv"] + [f"public_up_to_150k_{i}_240930.csv" for i in range(1, 13)]
PPP_COLS = ["BorrowerName", "BorrowerCity", "BorrowerState", "BorrowerZip", "JobsReported", "NAICSCode"]
PPP_SLIM = os.path.join(CACHE, "ppp_all_states.parquet")

def ppp_slim():
    """All PPP loans, trimmed to the columns we need (built once, then cached)."""
    if os.path.exists(PPP_SLIM):
        return PPP_SLIM
    import pyarrow as pa, pyarrow.parquet as pq
    os.makedirs(CACHE, exist_ok=True)
    schema = pa.schema([(c, pa.string()) for c in PPP_COLS])
    writer = pq.ParquetWriter(PPP_SLIM + ".tmp", schema)        # written piece by piece to keep memory low
    tmp = os.path.join(CACHE, "ppp_tmp.csv")
    for i, name in enumerate(PPP_FILES, 1):
        with requests.get(PPP_BASE + name, stream=True, timeout=900) as r:
            r.raise_for_status()
            with open(tmp, "wb") as f:
                for chunk in r.iter_content(1 << 22):
                    f.write(chunk)
        for ch in pd.read_csv(tmp, dtype=str, usecols=lambda c: c in PPP_COLS, chunksize=500_000,
                              low_memory=False, encoding="latin-1"):
            ch = ch.reindex(columns=PPP_COLS)
            writer.write_table(pa.Table.from_pandas(ch, schema=schema, preserve_index=False))
        os.remove(tmp)
        log(f"  PPP file {i}/{len(PPP_FILES)} done")
    writer.close()
    os.replace(PPP_SLIM + ".tmp", PPP_SLIM)
    return PPP_SLIM

def ppp_lookups(st):
    df = con.sql(f"SELECT * FROM read_parquet('{ppp_slim()}') WHERE BorrowerState = '{st}'").df()
    df["jobs"] = pd.to_numeric(df["JobsReported"], errors="coerce")
    df = df.dropna(subset=["jobs"])
    df["norm"] = df["BorrowerName"].map(ppp_match.norm_name)
    df["zip5"] = df["BorrowerZip"].fillna("").map(ppp_match.zip5)
    df["city_l"] = df["BorrowerCity"].fillna("").str.lower().str.strip()
    df["naics"] = df["NAICSCode"].fillna("")
    df = df[df["norm"] != ""]
    return ppp_match.build_lookups(df)

# ---------------- city order (biggest to smallest) ----------------
CENSUS_URLS = [   # newest first; city & town population estimates for every state
    "https://www2.census.gov/programs-surveys/popest/datasets/2020-2025/cities/totals/sub-est2025.csv",
    "https://www2.census.gov/programs-surveys/popest/datasets/2020-2024/cities/totals/sub-est2024.csv",
]
STATE_FIPS = {
    "01": "AL", "02": "AK", "04": "AZ", "05": "AR", "06": "CA", "08": "CO", "09": "CT", "10": "DE", "11": "DC",
    "12": "FL", "13": "GA", "15": "HI", "16": "ID", "17": "IL", "18": "IN", "19": "IA", "20": "KS", "21": "KY",
    "22": "LA", "23": "ME", "24": "MD", "25": "MA", "26": "MI", "27": "MN", "28": "MS", "29": "MO", "30": "MT",
    "31": "NE", "32": "NV", "33": "NH", "34": "NJ", "35": "NM", "36": "NY", "37": "NC", "38": "ND", "39": "OH",
    "40": "OK", "41": "OR", "42": "PA", "44": "RI", "45": "SC", "46": "SD", "47": "TN", "48": "TX", "49": "UT",
    "50": "VT", "51": "VA", "53": "WA", "54": "WV", "55": "WI", "56": "WY",
}

def city_key_of(s):
    """Same rule as the city_key column in Supabase: trimmed, single spaces, lower case."""
    return re.sub(r"\s+", " ", s.strip()).lower() if isinstance(s, str) else ""

_PLACE_WORDS = re.compile(r"\s+(charter township|township|city|village|town|borough|municipality|plantation|cdp)$")

def match_key(name):
    """Loose name used only to match Overture city names to Census names ("Detroit city" -> "detroit")."""
    n = city_key_of(name)
    n = re.sub(r"\s*\(balance\)$", "", n)
    n = re.sub(r"[-/].*\b(government|county)\b.*$", "", n)   # Nashville-Davidson metropolitan government
    n = re.sub(r"^(city|town|village|township) of\s+", "", n)
    n = _PLACE_WORDS.sub("", n)
    n = n.replace(".", "").replace("saint ", "st ")
    return re.sub(r"\s+", " ", n).strip()

_census = None

def census_populations():
    """{(state, match_key): population} for every U.S. city, town, village and township."""
    global _census
    if _census is not None:
        return _census
    path = os.path.join(CACHE, "census_cities.csv")
    if not os.path.exists(path):
        os.makedirs(CACHE, exist_ok=True)
        for url in CENSUS_URLS:
            try:
                r = requests.get(url, timeout=300)
                r.raise_for_status()
                with open(path, "wb") as f:
                    f.write(r.content)
                log("City populations downloaded from", url)
                break
            except Exception as exc:
                log("  could not get", url, "-", str(exc)[:120])
    _census = {}
    if not os.path.exists(path):
        log("No Census file - cities will be ordered by number of businesses instead")
        return _census
    df = pd.read_csv(path, dtype=str, encoding="latin-1")
    pop_col = sorted(c for c in df.columns if re.fullmatch(r"POPESTIMATE\d{4}", c))[-1]
    df = df[df["SUMLEV"].isin(["061", "162", "170", "172"])]
    pops = pd.to_numeric(df[pop_col], errors="coerce").fillna(0).astype(int)
    for fips, name, pop in zip(df["STATE"], df["NAME"], pops):
        st = STATE_FIPS.get(str(fips).zfill(2))
        if st:
            k = (st, match_key(name))
            _census[k] = max(_census.get(k, 0), pop)
    return _census

# ---------------- picking leads ----------------
def state_candidates(path):
    """Every business in the state file that passes the basic rules, ready to pick from."""
    df = con.sql(f"""
        SELECT overture_id, name, state, city, street, zip, lat, lon, confidence,
               coalesce(category, basic_category) AS category, category_path,
               phones[1] AS phone_raw, websites[1] AS website, emails[1] AS email
        FROM read_parquet('{path}')
        WHERE coalesce(operating_status, 'open') = 'open'
          AND confidence >= {MIN_CONF}
          AND len(phones) > 0
          AND brand IS NULL
          AND name IS NOT NULL
          AND NOT regexp_matches(coalesce(basic_category,'') || ' ' || coalesce(category_path,''), '{SKIP_KINDS}')
    """).df()
    df["phone"] = df.phone_raw.map(fmt_phone)
    df = df[df.phone != ""].copy()
    df["website"] = df.website.fillna("")
    df["email"] = df.email.fillna("")
    df["domain"] = df.website.map(domain_of)
    df["score"] = (df.website != "").astype(int) * 2 + (df.email != "").astype(int) + df.confidence
    df["industry"] = [industry_for(c, p) for c, p in zip(df.category, df.category_path)]
    df["city_key"] = df.city.map(city_key_of)
    return df

def build_city_list(st, sdf):
    """The state's cities, biggest population first (ties and unknowns: most businesses first)."""
    pops = census_populations()
    cities = []
    for key, g in sdf[sdf.city_key != ""].groupby("city_key"):
        spellings = Counter(str(c).strip() for c in g.city)
        name = spellings.most_common(1)[0][0]                       # most common spelling
        pop = max((pops.get((st, match_key(c)), 0) for c in spellings), default=0)
        cities.append({"state": st, "city_key": key, "city": name, "population": pop or None,
                       "businesses": int(len(g)), "status": "waiting", "industries_done": [], "added": 0})
    cities.sort(key=lambda c: (-(c["population"] or 0), -c["businesses"], c["city_key"]))
    for i, c in enumerate(cities, 1):
        c["rank"] = i
    log(f"{st}: {len(cities):,} cities, biggest first: " +
        ", ".join(f"{c['city']} ({c['population'] or '?'})" for c in cities[:8]))
    return cities

def city_list(db, st, sdf):
    """Load the state's saved city list, or make it the first time the agent reaches the state."""
    rows = [] if DRY_RUN else db.select("agent_city_progress", {"select": "*", "state": f"eq.{st}", "order": "rank"})
    if rows:
        return rows
    rows = build_city_list(st, sdf)
    if rows and not DRY_RUN:
        db.insert("agent_city_progress", rows, on_conflict="state,city_key", ignore_duplicates=True)
    return rows

def pick_city(cdf, seen, need):
    """Up to `need` new leads from one city, taking turns through all 23 industries.
    Also returns how many new leads each industry has left in this city."""
    df = cdf[~cdf.overture_id.isin(seen["ids"]) & ~cdf.phone.isin(seen["phones"])
             & ~((cdf.domain != "") & cdf.domain.isin(seen["domains"]))]
    df = df.sample(frac=1, random_state=int(time.time()) % 10_000).sort_values("score", ascending=False, kind="stable")
    df = df.drop_duplicates("phone").loc[lambda d: (d.domain == "") | ~d.duplicated("domain")]
    available = df.industry.value_counts().to_dict()
    queues = {ind: g.to_dict("records") for ind, g in df.groupby("industry", sort=False)}
    order = [ind for ind in INDUSTRIES if ind in queues]
    out, i = [], 0
    while len(out) < need and any(queues.values()):
        ind = order[i % len(order)]; i += 1
        if queues[ind]:
            out.append(queues[ind].pop(0))
    return out, available

def scrape_all(rows, deadline):
    done = 0
    with ThreadPoolExecutor(max_workers=WORKERS) as ex:
        futs = {ex.submit(contact_scrape.process, r): r for r in rows}
        for fut in as_completed(futs):
            r = futs[fut]
            try:
                _, res = fut.result()
                r.update(res)
            except Exception as exc:
                r["site_status"], r["site_note"] = "unreachable", str(exc)[:80]
            done += 1
            if done % 200 == 0:
                log(f"  {done}/{len(rows)} websites checked")
            if time.time() > deadline:
                log("  time limit reached - saving what's checked")
                for f in futs: f.cancel()
                break
    return [r for r in rows if r.get("site_status")]

COLS = ["overture_id", "state", "name", "category", "category_path", "industry", "street", "city", "zip",
        "phone", "website", "email", "email_type", "lat", "lon", "contact_name", "contact_title",
        "contact_phone", "contact_phone_type", "contact_email", "contact_found_on", "other_contacts",
        "site_status", "site_note", "ppp_jobs", "ppp_naics", "size_threshold", "meets_size", "tier",
        "excluded_reason", "source", "data_pulled"]
INTS, FLOATS = {"ppp_jobs", "size_threshold"}, {"lat", "lon"}

def clean(r):
    out = {}
    for c in COLS:
        v = r.get(c)
        if isinstance(v, str): v = v.strip()
        if v in ("", None) or (isinstance(v, float) and v != v): v = None
        elif c in INTS: v = int(float(v))
        elif c in FLOATS:
            try: v = float(v)
            except (TypeError, ValueError): v = None
        out[c] = v
    return out

# ---------------- one city ----------------
def add_size(rows, st, ppp):
    by_zip, by_city = ppp
    for r in rows:
        nm = ppp_match.norm_name(r.get("name"))
        hit = None
        if nm:
            z = ppp_match.zip5(r.get("zip") or "")
            if z: hit = by_zip.get((nm, z))
            if hit is None: hit = by_city.get((nm, r["city_key"], st))
        if hit:
            r["ppp_jobs"], r["ppp_naics"] = int(hit[0]), hit[1]
            r["size_threshold"] = MIN_EMPLOYEES
            r["meets_size"] = "yes" if hit[0] >= MIN_EMPLOYEES else "no"
        else:
            r["meets_size"] = "unknown"

def run_city(db, st, crow, state, need, deadline):
    """Add up to `need` leads from one city and record which industries are finished there."""
    cdf = state["sdf"][state["sdf"].city_key == crow["city_key"]]
    picks, available = pick_city(cdf, state["seen"], need)
    log(f"{st} / {crow['city']} (city #{crow['rank']}): {sum(available.values()):,} new leads left in "
        f"{len(available)} industries, taking {len(picks)}")

    rows, added = [], []
    if picks:
        if state["ppp"] is None:
            state["ppp"] = ppp_lookups(st)
        add_size(picks, st, state["ppp"])
        rows = scrape_all(picks, deadline)          # only the leads whose website check finished
        month = date.today().strftime("%Y-%m")
        for r in rows:
            r["email_type"] = email_type_for(r.get("email"))
            r["excluded_reason"] = excluded_for(r.get("website"), r.get("email"))
            r["tier"] = tier_for(r.get("site_status"), r.get("email"), r.get("contact_name"))
            r["source"] = "Overture Maps (CDLA-Permissive-2.0); company website; SBA PPP; daily agent"
            r["data_pulled"] = month
        if DRY_RUN:
            added = [clean(r) for r in rows]
            log(f"  DRY RUN - would save {len(added)} leads")
        elif rows:
            added = db.insert("businesses", [clean(r) for r in rows], on_conflict="overture_id",
                              ignore_duplicates=True, returning=True)
        for r in rows:                              # never pick these again
            state["seen"]["ids"].add(r["overture_id"])
            state["seen"]["phones"].add(r["phone"])
            if r.get("domain"): state["seen"]["domains"].add(r["domain"])

    # an industry is finished in this city when it has nothing new left
    handled = Counter(r["industry"] for r in rows)
    finished = [ind for ind in INDUSTRIES if available.get(ind, 0) - handled.get(ind, 0) <= 0]
    city_done = len(finished) == len(INDUSTRIES)
    values = {"industries_done": finished, "added": (crow.get("added") or 0) + len(added),
              "status": "done" if city_done else "working", "last_run": now()}
    if not crow.get("started_at"):
        values["started_at"] = now()
    if city_done:
        values["finished_at"] = now()
        log(f"  {crow['city']} is finished - every industry done")
    else:
        log(f"  {len(finished)}/{len(INDUSTRIES)} industries finished in {crow['city']}")
    db.update("agent_city_progress", {"state": st, "city_key": crow["city_key"]}, values)
    crow.update(values)
    return added

def load_state(db, prog, rel):
    st = prog["state"]
    db.update("agent_progress", {"state": st}, {"status": "working", "overture_release": rel})
    path = state_file(st, rel)
    existing = db.select("businesses", {"select": "id,overture_id,phone,website", "state": f"eq.{st}"})
    seen = {"ids": {r["overture_id"] for r in existing if r.get("overture_id")},
            "phones": {r["phone"] for r in existing if r.get("phone")},
            "domains": {domain_of(r.get("website")) for r in existing} - {""}}
    sdf = state_candidates(path)
    return {"sdf": sdf, "seen": seen, "cities": city_list(db, st, sdf), "ppp": None,
            "added_total": prog.get("added_total") or 0}

def now():
    return datetime.now(timezone.utc).isoformat()

def next_state(db, finished_states):
    if ONLY_STATE:
        progs = db.req("GET", "agent_progress", params={"select": "*", "state": f"eq.{ONLY_STATE}"}).json()
        return progs[0] if progs and progs[0]["status"] != "done" and ONLY_STATE not in finished_states else None
    params = {"select": "*", "status": "neq.done", "order": "sort_order", "limit": 1}
    if finished_states:
        params["state"] = "not.in.(" + ",".join(finished_states) + ")"
    progs = db.req("GET", "agent_progress", params=params).json()
    return progs[0] if progs else None

def main():
    if not SUPABASE_KEY:
        sys.exit("SUPABASE_SECRET_KEY is missing - add it under the repo's Settings > Secrets > Actions")
    started = time.time()
    deadline = started + TIME_BUDGET
    db = Supabase(SUPABASE_URL, SUPABASE_KEY)
    rel = latest_release()
    log("Overture release:", rel)

    all_added, left, states = [], DAILY_TARGET, {}
    worked, finished_states = [], []          # worked: (state, city, leads added, city finished?)
    for _ in range(1000):                         # safety stop
        if left <= 0 or time.time() > deadline - 600:
            break
        prog = next_state(db, finished_states)
        if not prog:
            log("Every state is done - nothing left to add")
            break
        st = prog["state"]
        if st not in states:
            states[st] = load_state(db, prog, rel)
        state = states[st]
        crow = next((c for c in state["cities"] if c.get("status") != "done"), None)
        if crow is None:                          # every city in this state is finished
            log(f"=== {st}: every city finished - moving to the next state ===")
            db.update("agent_progress", {"state": st}, {"status": "done", "last_run": now()})
            finished_states.append(st)
            continue
        added = run_city(db, st, crow, state, left, deadline)
        all_added += added; left -= len(added)
        worked.append((st, crow["city"], len(added), crow["status"] == "done"))
        state["added_total"] += len(added)
        db.update("agent_progress", {"state": st}, {"added_total": state["added_total"], "last_run": now()})
        if not added and crow["status"] != "done":
            break                                 # out of time for website checks

    df = pd.DataFrame(all_added)
    st_list = list(dict.fromkeys(w[0] for w in worked))
    city_note = "; ".join(f"{s} {c} +{n}" + (" (finished)" if done else "") for s, c, n, done in worked)
    summary = {
        "state": st_list[0] if len(st_list) == 1 else None,
        "round": None,
        "added": len(all_added),
        "tiers": df.tier.value_counts().to_dict() if len(df) else {},
        "industries": df.industry.value_counts().to_dict() if len(df) else {},
        "cities": int(df.city.nunique()) if len(df) else 0,
        "note": ("DRY RUN " if DRY_RUN else "") + "cities: " + (city_note or "none") + f"; release {rel}",
        "finished_at": now(),
    }
    log("Added:", summary["added"], "| tiers:", summary["tiers"])
    log("Cities:", city_note)
    log("Industries:", summary["industries"])
    if not DRY_RUN:
        db.insert("agent_runs", [summary])
    log(f"DONE in {(time.time() - started) / 60:.0f} min")

if __name__ == "__main__":
    main()

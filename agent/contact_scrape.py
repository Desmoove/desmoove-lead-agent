#!/usr/bin/env python3
"""
contact_scrape.py - Find the owner / CEO / president (and similar decision-makers)
on each business's OWN website, plus a matching email when one is published.

Setup (once per session):
    pip install requests

Usage:
    python contact_scrape.py --in leads_pool.csv --out leads_contacts.csv --limit 50   (test)
    python contact_scrape.py --in leads_pool.csv --out part2.csv --start 2000 --limit 2000   (a chunk)
    python contact_scrape.py --in leads_pool.csv --out leads_contacts.csv

Adds these columns:
    contact_name, contact_title   best decision-maker found (owner/CEO/president first)
    contact_phone                 phone listed next to that person's name, else the
                                  business main line from your file
    contact_phone_type            "listed with name" or "main line"
    contact_email                 an email that matches that person's name, if published
    contact_found_on              the page the name came from
    other_contacts                up to 3 more people, "Name (Title)" separated by ;
    email                         filled with a general email if the row had none
    site_status                   ok / no_website / blocked_by_robots / blocked_by_site / unreachable

It only reads public pages the business published about itself, one site per
worker at a time, and respects robots.txt. Many small businesses don't list
their owner online, so expect many rows to come back empty.
"""
import argparse
import csv
import html
import re
import sys
import time
import urllib.robotparser
from concurrent.futures import ThreadPoolExecutor, as_completed
from urllib.parse import urljoin, urlparse

import requests
import urllib3

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

USER_AGENT = "Mozilla/5.0 (compatible; desmoove-lead-builder/1.0; +https://desmoove.com)"
MAX_PAGES = 5

PAGE_HINTS = re.compile(
    r"about|team|leadership|staff|people|our-story|who-we-are|attorneys|lawyers|"
    r"doctors|physicians|providers|management|executives|contact|principals",
    re.IGNORECASE,
)

TITLE_RANK = [
    (1, r"co-?owner|owner|co-?founder|founder|ceo|chief executive officer|president|"
        r"managing partner|managing member|principal"),
    (2, r"partner|managing director|general manager|executive director|administrator|"
        r"director of operations"),
    (3, r"coo|chief operating officer|cfo|chief financial officer|controller|"
        r"hr director|director of human resources|human resources (?:manager|director)|"
        r"hr manager|office manager|practice manager|operations manager"),
]
TITLE_ANY = "|".join(p for _, p in TITLE_RANK)
TITLE_RE = re.compile(rf"\b(?:{TITLE_ANY})\b", re.IGNORECASE)

NAME = r"[A-Z][a-zA-Z'\u2019\-]+(?:\s+[A-Z]\.?)?(?:\s+[A-Z][a-zA-Z'\u2019\-]+){1,2}"
NAME_ONLY = re.compile(rf"^(?:Dr\.?\s+|Mr\.?\s+|Mrs\.?\s+|Ms\.?\s+)?(?P<name>{NAME})(?:,\s*(?:Esq\.?|DDS|DMD|MD|CPA|PE|JD))?$")
NAME_THEN_TITLE = re.compile(
    rf"^(?:Dr\.?\s+|Mr\.?\s+|Mrs\.?\s+|Ms\.?\s+)?(?P<name>{NAME})\s*(?:,|[-\u2013\u2014|:\u2022]|\()\s*(?P<title>[^|]{{2,80}})$"
)
TITLE_THEN_NAME = re.compile(
    rf"^(?P<title>[^:|\u2013\u2014]{{2,60}})\s*(?:[:|\u2013\u2014-])\s*(?:Dr\.?\s+|Mr\.?\s+|Mrs\.?\s+|Ms\.?\s+)?(?P<name>{NAME})$"
)

BAD_WORDS = {
    "our", "team", "contact", "us", "about", "law", "firm", "group", "services",
    "service", "home", "meet", "the", "welcome", "office", "phone", "email", "call",
    "get", "free", "read", "more", "learn", "view", "staff", "leadership", "careers",
    "privacy", "policy", "terms", "copyright", "rights", "reserved", "insurance",
    "dental", "medical", "clinic", "center", "company", "inc", "llc", "and", "of",
    "for", "with", "your", "business", "support", "customer", "request", "quote",
    "schedule", "appointment", "visit", "hours", "location", "locations", "north",
    "south", "east", "west", "street", "avenue", "road", "suite", "send", "message",
    "follow", "share", "facebook", "twitter", "linkedin", "instagram", "youtube",
}

BAD_WORDS |= {
    "book", "now", "inherited", "property", "arizona", "california", "texas", "florida",
    "michigan", "nevada", "state", "bar", "tax", "section", "workspace", "admins", "admin",
    "corporate", "website", "who", "we", "are", "difficult", "won", "talk", "apple",
    "premium", "login", "log", "sign", "portal", "department", "association", "court",
    "county", "society", "institute", "foundation", "university", "school", "college",
    "hospital", "board", "council", "committee", "chapter", "principal", "engineer",
    "manager", "director", "president", "owner", "founder", "partner", "attorney",
    "attorneys", "architect", "officer", "chief", "executive", "vice", "assistant",
    "associate", "administrator", "coordinator", "specialist", "consultant",
    "accountant", "advisor", "died", "inherit", "estate", "planning", "probate",
    "move", "out", "possession", "won't", "won\u2019t", "can't", "don't", "in",
}

EMAIL_RE = re.compile(r"[A-Za-z0-9._%+\-]+@[A-Za-z0-9\-]+(?:\.[A-Za-z0-9\-]+)*\.[A-Za-z]{2,}")
BAD_EXT = (".png", ".jpg", ".jpeg", ".gif", ".webp", ".svg", ".js", ".css", ".woff", ".pdf")
BAD_EMAIL_DOMAINS = ("sentry.io", "wixpress.com", "example.com", "domain.com", "yourdomain.com", "w3.org", "schema.org")
GENERIC_LOCALS = ("info", "contact", "hello", "office", "sales", "admin", "support", "service", "services",
                  "mail", "team", "noreply", "no-reply", "privacy", "webmaster", "postmaster", "abuse")

FIELDS_ADDED = ["contact_name", "contact_title", "contact_phone", "contact_phone_type",
                "contact_email", "contact_found_on", "other_contacts", "email", "site_status", "site_note"]


PHONE_RE = re.compile(
    r"\(?\b(\d{3})\)?[\s.\-]+(\d{3})[\s.\-]+(\d{4})\b(?:\s*(?:ext\.?|x|extension)\s*(\d{1,5}))?",
    re.IGNORECASE,
)


def fmt_phone(m):
    out = f"({m.group(1)}) {m.group(2)}-{m.group(3)}"
    return out + (f" x{m.group(4)}" if m.group(4) else "")


def phone_near(lines, start):
    """Phone listed on the line(s) right after a person's name/title."""
    for j in range(start, min(start + 4, len(lines))):
        line = lines[j]
        if j > start and (NAME_ONLY.match(line) or NAME_THEN_TITLE.match(line)):
            break  # reached the next person
        m = PHONE_RE.search(line)
        if m:
            return fmt_phone(m)
    return ""


def valid_name(name):
    tokens = re.split(r"\s+", name.strip())
    if not 2 <= len(tokens) <= 4:
        return False
    for t in tokens:
        low = t.lower().strip(".")
        if low in BAD_WORDS or any(ch.isdigit() for ch in t):
            return False
    return True


BAD_TITLE = re.compile(
    r"login|log in|sign in|portal|died|\buser\b|\busers\b|\bif you\b|\byour\b|"
    r"\bapple\b|partner with|premium partner|owner's|owner\u2019s|\bnow\b|\bwebsite\b|\bpossession\b",
    re.IGNORECASE,
)


def title_ok(title):
    return bool(title) and len(title.split()) <= 8 and not BAD_TITLE.search(title)


def title_rank(title):
    # "Vice President", "Assistant Vice President" etc. are not the owner/president
    if re.search(r"\b(?:vice|assistant|associate|deputy|regional)[\s\-]+president\b", title, re.IGNORECASE):
        return 4
    for rank, pat in TITLE_RANK:
        if re.search(rf"\b(?:{pat})\b", title, re.IGNORECASE):
            return rank
    return 9


def clean_title(title):
    title = PHONE_RE.sub("", title)
    title = re.sub(r"\s+", " ", title).strip(" ,;:-\u2013\u2014|\u2022")
    return title[:80]


def html_to_lines(h):
    h = re.sub(r"(?is)<(script|style|noscript)\b.*?>.*?</\1>", " ", h)
    h = re.sub(r"(?i)<br\s*/?>|</(p|div|li|h\d|tr|td|section|article|span|a|strong|em|b)>", "\n", h)
    h = re.sub(r"(?s)<[^>]+>", " ", h)
    h = html.unescape(h)
    lines = [re.sub(r"\s+", " ", l).strip() for l in h.split("\n")]
    return [l for l in lines if l]


def find_people(page_html):
    """Return list of (name, title, phone) found on one page."""
    lines = html_to_lines(page_html)
    found = []
    used = set()  # title lines already paired with the name above them
    for i, line in enumerate(lines):
        if len(line) > 120 or i in used:
            continue
        m = NAME_THEN_TITLE.match(line)
        if m and TITLE_RE.search(m.group("title")) and valid_name(m.group("name")):
            found.append((m.group("name"), clean_title(m.group("title")), phone_near(lines, i)))
            continue
        m = TITLE_THEN_NAME.match(line)
        if m and TITLE_RE.search(m.group("title")) and valid_name(m.group("name")):
            found.append((m.group("name"), clean_title(m.group("title")), phone_near(lines, i)))
            continue
        m = NAME_ONLY.match(line)
        if m and valid_name(m.group("name")) and i + 1 < len(lines):
            nxt = lines[i + 1]
            if len(nxt) <= 70 and TITLE_RE.search(nxt) and not any(ch.isdigit() for ch in nxt):
                found.append((m.group("name"), clean_title(nxt), phone_near(lines, i + 1)))
                used.add(i + 1)
                continue
        if TITLE_RE.fullmatch(line) is not None or (len(line) <= 60 and TITLE_RE.search(line) and not NAME_ONLY.match(line)):
            if i + 1 < len(lines):
                m2 = NAME_ONLY.match(lines[i + 1])
                next_is_title = i + 2 < len(lines) and len(lines[i + 2]) <= 70 and TITLE_RE.search(lines[i + 2])
                # if the name is followed by its own title, the title above belongs to the previous person
                if (m2 and valid_name(m2.group("name")) and len(line) <= 60
                        and not any(ch.isdigit() for ch in line) and not next_is_title):
                    found.append((m2.group("name"), clean_title(line), phone_near(lines, i + 1)))
    return [(n, t, ph) for n, t, ph in found if title_ok(t)]


def extract_emails(page_html):
    text = html.unescape(page_html).replace("[at]", "@").replace("(at)", "@")
    out = []
    for m in EMAIL_RE.findall(text):
        e = m.lower().strip(".")
        if e.endswith(BAD_EXT):
            continue
        local, _, dom = e.partition("@")
        if any(dom == d or dom.endswith("." + d) for d in BAD_EMAIL_DOMAINS):
            continue
        if e not in out:
            out.append(e)
    return out


def match_email(name, emails):
    parts = [re.sub(r"[^a-z]", "", p.lower()) for p in name.split()]
    parts = [p for p in parts if p]
    if len(parts) < 2:
        return ""
    first, last = parts[0], parts[-1]
    candidates = {first, last, first + last, first + "." + last, first[0] + last,
                  first + last[0], first + "_" + last, first + "-" + last, last + first[0]}
    for e in emails:
        local = e.split("@")[0]
        if local in GENERIC_LOCALS:
            continue
        if local in candidates:
            return e
    return ""


_robots = {}


def allowed(url):
    base = "{0.scheme}://{0.netloc}".format(urlparse(url))
    rp = _robots.get(base)
    if rp is None:
        rp = urllib.robotparser.RobotFileParser()
        try:
            r = requests.get(base + "/robots.txt", headers={"User-Agent": USER_AGENT}, timeout=8)
            rp.parse(r.text.splitlines() if r.status_code == 200 else [])
        except requests.RequestException:
            rp.parse([])
        _robots[base] = rp
    return rp.can_fetch(USER_AGENT, url)


HEADERS = {
    "User-Agent": USER_AGENT,
    "Accept": "text/html,application/xhtml+xml",
    "Accept-Language": "en-US,en;q=0.9",
}


def fetch_status(url):
    """Return (html, status, note). status is an HTTP code, or 0 if the site never answered."""
    status, note = 0, ""
    for attempt in range(2):
        for verify in (True, False):
            try:
                r = requests.get(url, headers=HEADERS, timeout=15, allow_redirects=True, verify=verify)
                status = r.status_code
                if r.status_code == 200 and "html" in r.headers.get("Content-Type", "").lower():
                    return r.text[:600000], 200, ""
                if r.status_code in (401, 403, 429):
                    return "", r.status_code, f"http {r.status_code}"
                note = f"http {r.status_code}" if r.status_code != 200 else "not an html page"
                break
            except requests.exceptions.SSLError:
                note = "certificate problem"
                continue  # try once more without certificate checking (public pages only)
            except requests.RequestException as exc:
                note = type(exc).__name__
                break
        time.sleep(1.5)
    return "", status, note


def fetch(url):
    return fetch_status(url)[0]


def url_variants(url):
    p = urlparse(url)
    host = p.netloc
    alt_host = host[4:] if host.startswith("www.") else "www." + host
    seen, out = set(), []
    for scheme in (p.scheme, "http" if p.scheme == "https" else "https"):
        for h in (host, alt_host):
            u = p._replace(scheme=scheme, netloc=h).geturl()
            if u not in seen:
                seen.add(u)
                out.append(u)
    return out


def root_domain(url):
    host = urlparse(url).netloc.lower()
    parts = host.split(".")
    return ".".join(parts[-2:]) if len(parts) >= 2 else host


def pick_pages(home_url, home_html):
    base = root_domain(home_url)
    pages = []
    for href in re.findall(r'href=["\']([^"\'#]+)["\']', home_html, re.IGNORECASE):
        if href.lower().startswith(("mailto:", "tel:", "javascript:")):
            continue
        full = urljoin(home_url, href)
        p = urlparse(full)
        if p.scheme not in ("http", "https") or root_domain(full) != base:
            continue
        if PAGE_HINTS.search(p.path) and full not in pages and full.rstrip("/") != home_url.rstrip("/"):
            pages.append(full)
    if not pages:
        pages = [urljoin(home_url, x) for x in ("/about", "/about-us", "/team", "/our-team", "/contact")]
    return pages[: MAX_PAGES - 1]


def scrape(website):
    res = {k: "" for k in FIELDS_ADDED}
    res["site_status"] = "ok"
    if not website:
        res["site_status"] = "no_website"
        return res
    if not allowed(website):
        res["site_status"] = "blocked_by_robots"
        return res
    home, statuses, notes = "", [], []
    for variant in url_variants(website):
        home, status, note = fetch_status(variant)
        statuses.append(status)
        notes.append(note)
        if home:
            website = variant
            break
        if status in (401, 403, 429):
            break
    if not home:
        res["site_status"] = "blocked_by_site" if any(x in (401, 403, 429) for x in statuses) else "unreachable"
        res["site_note"] = "; ".join(sorted({n for n in notes if n}))[:80]
        return res

    people = {}   # name -> (rank, title, page)
    emails = []
    sources = [(website, home)]
    for page in pick_pages(website, home):
        if allowed(page):
            sources.append((page, fetch(page)))
            time.sleep(0.5)
    for url, h in sources:
        if not h:
            continue
        for e in extract_emails(h):
            if e not in emails:
                emails.append(e)
        for name, title, phone in find_people(h):
            rank = title_rank(title)
            if name not in people or rank < people[name][0]:
                people[name] = (rank, title, url, phone)

    if people:
        ordered = sorted(people.items(), key=lambda kv: kv[1][0])
        best_name, (_, best_title, best_url, best_phone) = ordered[0]
        res["contact_name"] = best_name
        res["contact_title"] = best_title
        res["contact_found_on"] = best_url
        if best_phone:
            res["contact_phone"] = best_phone
            res["contact_phone_type"] = "listed with name"
        res["contact_email"] = match_email(best_name, emails)
        others = [f"{n} ({t[1]})" for n, t in ordered[1:4]]
        res["other_contacts"] = "; ".join(others)
    if emails:
        generic = [e for e in emails if e.split("@")[0] in GENERIC_LOCALS]
        res["email"] = (generic or emails)[0]
    return res


def process(row):
    res = scrape((row.get("website") or "").strip())
    if (row.get("email") or "").strip():
        res["email"] = row["email"].strip()  # keep the email already in the file
    if not res["contact_phone"] and (row.get("phone") or "").strip():
        res["contact_phone"] = row["phone"].strip()  # business main line
        res["contact_phone_type"] = "main line"
    return row, res


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--in", dest="infile", default="leads_pool.csv")
    ap.add_argument("--out", default="leads_contacts.csv")
    ap.add_argument("--workers", type=int, default=8)
    ap.add_argument("--start", type=int, default=0,
                    help="skip the first N rows (use with --limit to run the file in chunks)")
    ap.add_argument("--limit", type=int, default=0,
                    help="only process this many rows (after --start)")
    args = ap.parse_args()

    with open(args.infile, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        rows = list(reader)
        base = list(reader.fieldnames or [])
    rows = rows[args.start:]
    if args.limit:
        rows = rows[: args.limit]
    fields = base + [c for c in FIELDS_ADDED if c not in base]

    results, done = [], 0
    try:
        with ThreadPoolExecutor(max_workers=args.workers) as pool:
            futs = [pool.submit(process, r) for r in rows]
            for fut in as_completed(futs):
                try:
                    row, res = fut.result()
                except Exception as exc:
                    print(f"  ! error: {exc}", file=sys.stderr)
                    continue
                row.update(res)
                results.append(row)
                done += 1
                if done % 25 == 0:
                    print(f"  {done}/{len(rows)} sites done")
                if done % 100 == 0:
                    with open(args.out, "w", newline="", encoding="utf-8") as pf:
                        pw = csv.DictWriter(pf, fieldnames=fields, extrasaction="ignore")
                        pw.writeheader()
                        pw.writerows(results)
                    print(f"  progress saved to {args.out}")
    except KeyboardInterrupt:
        print("Stopped early, saving what was finished...")

    with open(args.out, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=fields, extrasaction="ignore")
        w.writeheader()
        w.writerows(results)

    named = sum(1 for r in results if r.get("contact_name"))
    with_email = sum(1 for r in results if r.get("contact_email"))
    print(f"Done. {len(results)} rows -> {args.out}; {named} with a contact name, "
          f"{with_email} with a matching personal email.")


if __name__ == "__main__":
    main()

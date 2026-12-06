"""
Daily lead report: emails (and, once texting works, texts) Desmoove a summary
of the last 24 hours of lead-agent runs, sent through GoHighLevel.

Needs:
  SUPABASE_SECRET_KEY   GitHub secret (already used by the agent)
  GHL_TOKEN             GitHub secret: GHL private integration "Lead Agent Reports"
Optional GitHub variables:
  REPORT_CONTACT_ID     GHL contact that gets the report (default: Desmoove (Owner))
  REPORT_EMAIL          email address to send to (default: mrrprintnmarketing@gmail.com)
  REPORT_SMS            "1" to also send a text (turn on once the toll-free number is verified)
"""
import os
import sys
from collections import Counter
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import requests

SUPABASE_URL = os.environ.get("SUPABASE_URL", "https://iavfgjoosstqpuppwlrc.supabase.co").rstrip("/")
SUPABASE_KEY = os.environ.get("SUPABASE_SECRET_KEY", "")
GHL_TOKEN = os.environ.get("GHL_TOKEN", "")
CONTACT_ID = os.environ.get("REPORT_CONTACT_ID") or "YZBDyeXmzINFvwZjXebA"
EMAIL_TO = os.environ.get("REPORT_EMAIL") or "mrrprintnmarketing@gmail.com"
SEND_SMS = (os.environ.get("REPORT_SMS") or "0") == "1"
TEST = (os.environ.get("REPORT_TEST") or "0") == "1"
GHL_URL = "https://services.leadconnectorhq.com/conversations/messages"

if not SUPABASE_KEY or not GHL_TOKEN:
    sys.exit("Missing SUPABASE_SECRET_KEY or GHL_TOKEN secret.")

sb = requests.Session()
sb.headers.update({"apikey": SUPABASE_KEY})
if SUPABASE_KEY.startswith("eyJ"):
    sb.headers["Authorization"] = f"Bearer {SUPABASE_KEY}"


def runs_last_24h():
    since = (datetime.now(timezone.utc) - timedelta(hours=24)).isoformat()
    r = sb.get(f"{SUPABASE_URL}/rest/v1/agent_runs",
               params={"select": "*", "started_at": f"gte.{since}", "order": "started_at.asc"}, timeout=60)
    r.raise_for_status()
    return r.json()


def count(params=None):
    r = sb.get(f"{SUPABASE_URL}/rest/v1/businesses",
               params={"select": "id", "limit": "1", **(params or {})},
               headers={"Prefer": "count=exact"}, timeout=120)
    r.raise_for_status()
    return int(r.headers.get("Content-Range", "*/0").split("/")[-1])


def fmt(n):
    return f"{n:,}"


runs = runs_last_24h()
added = sum(r.get("added") or 0 for r in runs)
tiers = Counter()
for r in runs:
    tiers.update(r.get("tiers") or {})
cities = sum(r.get("cities") or 0 for r in runs)
states = sorted({r.get("state") for r in runs if r.get("state")})
total = count()
agent_total = count({"source": "ilike.*daily agent*"})

today = datetime.now(ZoneInfo("America/New_York")).strftime("%B %-d, %Y")
prefix = "TEST - " if TEST else ""
tier_line = " | ".join(f"{k} {fmt(tiers[k])}" for k in sorted(tiers)) or "none"
state_line = ", ".join(states) or "none"

if runs:
    status = f"{len(runs)} run(s) in the last 24 hours."
else:
    status = "No runs finished in the last 24 hours. Check GitHub Actions."

html = f"""<p><b>{prefix}Desmoove Daily Lead Report</b><br>{today}</p>
<p>{status}</p>
<p><b>New leads (last 24 hours):</b> {fmt(added)}<br>
<b>States:</b> {state_line}<br>
<b>Tiers:</b> {tier_line}<br>
<b>Cities covered:</b> {fmt(cities)}<br>
<b>Leads added by the agent so far:</b> {fmt(agent_total)}<br>
<b>Total leads in database:</b> {fmt(total)}</p>
<p>Today's GHL upload file and the Flexible Resources file are in the Supabase storage bucket "desmoove-leads".</p>
<p>Derreis<br>Desmoove Print &amp; Marketing</p>"""

sms = (f"{prefix}Desmoove Lead Report ({today})\n"
       f"New leads (24h): {fmt(added)} ({state_line})\n"
       f"Tiers: {tier_line}\n"
       f"Total in database: {fmt(total)}")

ghl = {"Authorization": f"Bearer {GHL_TOKEN}", "Version": "2021-04-15",
       "Content-Type": "application/json", "Accept": "application/json"}


def send(body):
    r = requests.post(GHL_URL, json=body, headers=ghl, timeout=60)
    print(body["type"], r.status_code, r.text[:300])
    r.raise_for_status()


send({"type": "Email", "contactId": CONTACT_ID, "emailTo": EMAIL_TO,
      "subject": f"{prefix}Desmoove Daily Lead Report, {today}", "html": html})
if SEND_SMS:
    send({"type": "SMS", "contactId": CONTACT_ID, "message": sms})
print("Report sent.")

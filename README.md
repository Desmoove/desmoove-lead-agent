# Desmoove daily lead agent

GitHub runs `agent/daily_leads.py` **4 times a day** (around 12:13 AM, 6:13 AM, 12:13 PM and 6:13 PM Eastern). Each run adds about **1,000 new leads** to the Supabase project "Desmoove Leads", so about 4,000 a day.

## How it works: strictly city by city
1. Takes the current state: Michigan first, then the next state in the `agent_progress` order, until every U.S. state is done.
2. The first time it reaches a state, it lists that state's cities **biggest to smallest** (U.S. Census population) and saves the list in `agent_city_progress`. For Michigan: Detroit, Grand Rapids, Warren, Sterling Heights, Ann Arbor, Lansing…
3. Works on **one city at a time**, taking turns through **all 23 industries** in that city.
4. A city is finished when every industry has nothing new left in it. If a city runs out in the middle of a run, the agent carries on with the next city (and, after a state's last city, the next state) until it has 1,000 leads.
5. Reads businesses from **Overture Maps**, which is free and updated monthly, and skips anything already in Supabase, matching on the Overture ID, phone number or website.
6. Checks each company website for an owner or decision-maker, emails and a direct phone number.
7. Matches SBA PPP records to estimate employee counts.
8. Saves the leads to `businesses` and writes a summary row to `agent_runs`.

.org/.edu/.gov businesses are kept, because Desmoove sells print to everyone. They are marked in `excluded_reason`, so they never go into client orders.

## Lead folders (Supabase → Storage → desmoove-leads)
Right after every run, `agent/build_files.py` updates these folders of CSV files. A date's files keep growing until that day's last run (about 6:13 PM Eastern), so send the client the previous day's New Leads file each morning:
- **Master/**: every lead ever added, with the date it was added, when it went to GHL and when it was sent to the client.
- **States/<State>/<City>.csv**: each city's leads, under its state (for example States/Michigan/Detroit.csv).
- **GHL Exports/GHL Upload <date>.csv**: a new file after every run with only the leads that were never in a GHL file before, ready to import into GHL.
- **Clients/Flexible Resources/**: `Flexible Resources - All Leads Sent.csv` is the client's master sheet (updated every day), and `New Leads/New Leads <date>.csv` has only that day's new leads, so you send the client just the new ones. Only leads with a phone number go to the client, and no lead or phone number is ever sent twice. New leads are sent automatically after each run.
- **Needs Phone Number/**: leads with no phone number, to look up by hand.

To rebuild only the folders: **Actions → Daily lead agent → Run workflow** and set "Only rebuild the lead folders" to 1.

## Where to see progress (Supabase)
- `agent_current_city`: the state and city the agent is on now, and which industries are finished there.
- `agent_city_progress`: every city in order, with its status, finished industries and leads added.
- `agent_summary`: each state's status and number of leads.
- `agent_runs`: one row per day, with leads added, tiers, industries and the cities worked.

## Settings
These go under **Settings → Secrets and variables → Actions**:
- Secret `SUPABASE_SECRET_KEY` (required).
- Variable `DAILY_TARGET` (default 1000).

## Run it by hand
Go to **Actions → Daily lead agent → Run workflow**. You can set how many leads to add, force one state, or do a test run that saves nothing.

# Desmoove daily lead agent

Every morning (about 6:13 AM Eastern) GitHub runs `agent/daily_leads.py`, which adds about **1,000 new leads** to the Supabase project "Desmoove Leads".

## What it does each day
1. Picks the next state: Michigan first, then the Midwest, then every other state. Each state gets 5,000 leads per round before the agent moves on. After every state has had a round, round 2 starts with the next-best leads.
2. Reads that state's businesses from **Overture Maps**, which is free and updated monthly.
3. Skips anything already in Supabase, matching on the Overture ID, phone number or website.
4. Picks the best new leads, spread across **every industry** and **every city**.
5. Checks each company website for an owner or decision-maker, emails and a direct phone number.
6. Matches SBA PPP records to estimate employee counts.
7. Saves the leads to `businesses` and writes a summary row to `agent_runs`.

.org/.edu/.gov businesses are kept, because Desmoove sells print to everyone. They are marked in `excluded_reason`, so they never go into client orders.

## Where to see progress (Supabase)
- `agent_summary`: each state's round, status and number of leads.
- `agent_runs`: one row per day, with leads added, tiers, industries and number of cities.

## Settings
These go under **Settings → Secrets and variables → Actions**:
- Secret `SUPABASE_SECRET_KEY` (required).
- Variable `DAILY_TARGET` (default 1000).
- Variable `ROUND_SIZE` (default 5000).

## Run it by hand
Go to **Actions → Daily lead agent → Run workflow**. You can set how many leads to add, force one state, or do a test run that saves nothing.

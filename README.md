# Job Collector

A small, free data pipeline that collects job postings from about 20 public sources three times a day, filters and validates them, and writes clean JSON. It runs on GitHub Actions; no server and no database.

## What it does

1. **Extract**: reads public job feeds and APIs:
   - Company applicant systems: Ashby, Greenhouse, Lever, Personio, Recruitee, Workable, SmartRecruiters (2,000+ companies in `data/companies.json`, extended automatically from `candidates.txt`)
   - Bundesagentur für Arbeit job search
   - Job search APIs: Adzuna, Jooble
   - Remote boards: Arbeitnow, Himalayas, Jobicy, RemoteOK, Remotive, We Work Remotely, Working Nomads
   - Public LinkedIn, XING, StepStone and Instaffo job pages (no login)
   - Hacker News "Who is hiring"
   - Freelance project lists (freelancermap and others), kept in a separate output
2. **Transform**: normalises titles, companies, locations and salaries; filters by title, tech stack, location and age; removes duplicates across sources.
3. **Validate**: opens job links and drops postings that are gone. Jobs from applicant systems count as live only while the company's own feed still lists them.
4. **Load**: commits the results to `out/` and keeps state in `data/` (seen jobs, API budgets, source history).

## Output

| File | Content |
|---|---|
| `out/latest.json` | all current matches (`collectedAt`, `count`, `jobs`) |
| `out/new.json` | only jobs not seen in earlier runs |
| `out/freelance.json` | freelance projects |
| `out/status.json` | health per source (fetched, kept, errors, runs in a row without results) and link-check counts |
| `out/summary.md` | human-readable report of the last run |

## How it runs

- `.github/workflows/collect.yml`: cron 3× a day, plus a manual **Run workflow** button
- Hard time limits per source, so a run always finishes and saves its results within GitHub's 45-minute limit
- API keys (Adzuna, Jooble) live only in GitHub Secrets
- Free-tier API budgets are tracked per day, week and 30 days

## Configuration

All filters live in `config.json`: title keywords, stack keywords, locations and radius, maximum age, exclusions, per-source settings.

## Tech

Python 3.12 (standard library only, no dependencies) · GitHub Actions · JSON / RSS / XML / HTML parsing · REST APIs

Built with AI pair programming (Claude Code). Design, review and operation by me.

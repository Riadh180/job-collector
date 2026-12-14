#!/usr/bin/env python3
"""Job collector: a small data pipeline that gathers, filters and validates job postings.

Pulls job postings from company job-board feeds (Ashby, Greenhouse, Lever, Personio,
Recruitee, Workable, SmartRecruiters), the Bundesagentur für Arbeit job search, and a few
remote job boards with public APIs. Filters them by title, stack, location and freshness,
removes duplicates and writes:

  out/latest.json   all matching jobs found in this run (with firstSeen dates)
  out/new.json      only the jobs never seen before
  out/status.json   which sources worked / failed, counts
  data/seen.json    memory of every job id already seen (id -> firstSeen)
  data/companies.json  company feeds in use (grows automatically via probing)

Standard library only. Run:  python collector.py            (collect)
                             python collector.py --probe    (also probe candidates.txt)
"""
import concurrent.futures as cf

# 24 Nov 2026: hard time limits so a run never hits GitHub's 45-minute cut-off.
DEADLINES = {"boards": float("inf"), "probe": float("inf"), "companies": float("inf")}
import datetime as dt
import html
import json
import os
import re
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET

ROOT = os.path.dirname(os.path.abspath(__file__))
CFG = json.load(open(os.path.join(ROOT, "config.json"), encoding="utf-8"))
NOW = dt.datetime.now(dt.timezone.utc)
TODAY = NOW.strftime("%Y-%m-%d")
UA = "Mozilla/5.0 (compatible; job-radar-collector/1.0; +https://github.com/Riadh180/job-collector)"
STATUS = {"sources": {}, "errors": {}}


# ---------------------------------------------------------------- helpers
T_START = time.time()
PHASE = ["start"]
ACTIVE = {}  # thread name -> (url, started) of the request it is waiting on


def log(msg):
    """Progress line in the GitHub log (27 Nov 2026: a run was killed and the log showed nothing)."""
    m, sec = divmod(int(time.time() - T_START), 60)
    print(f"[{m:02d}:{sec:02d}] {msg}", flush=True)


def _heartbeat():
    while True:
        time.sleep(60)
        slow = [(n, u, int(time.time() - t)) for n, (u, t) in list(ACTIVE.items()) if time.time() - t > 20]
        log(f"… still working: phase '{PHASE[0]}', {len(ACTIVE)} open requests"
            + "".join(f"\n          waiting {sec}s on {u[:140]}" for _, u, sec in sorted(slow, key=lambda x: -x[2])[:8]))


HARD_STOP = [float("inf")]  # set in main: after it, every request fails at once so the run still writes its results


def _read_capped(r, wall=60, cap=8_000_000):
    """Read a response, but never longer than `wall` seconds or `cap` bytes (27 Nov 2026: a run hung
    until GitHub's 45-minute limit and nothing was saved)."""
    t0, parts, n = time.time(), [], 0
    while True:
        chunk = r.read(65536)
        if not chunk:
            break
        parts.append(chunk)
        n += len(chunk)
        if n > cap or time.time() - t0 > wall:
            break
    return b"".join(parts)


def http(url, headers=None, timeout=25, retries=1):
    if time.time() > DEADLINES.get("boards", float("inf")):
        return 0, b""  # job-board phase is out of time: every board stops and keeps what it has
    if time.time() > HARD_STOP[0]:
        raise TimeoutError("run time budget used up")
    h = {"User-Agent": UA, "Accept": "application/json, text/xml, */*"}
    if headers:
        h.update(headers)
    last = None
    for attempt in range(retries + 1):
        try:
            req = urllib.request.Request(url, headers=h)
            ACTIVE[threading.current_thread().name] = (url, time.time())
            try:
                with urllib.request.urlopen(req, timeout=timeout) as r:
                    return r.status, _read_capped(r)
            finally:
                ACTIVE.pop(threading.current_thread().name, None)
        except urllib.error.HTTPError as e:
            if e.code == 429 and attempt < retries:  # rate limited: wait (Retry-After if given) and try again
                try:
                    wait = min(30, max(3, int(e.headers.get("Retry-After") or 0)))
                except Exception:
                    wait = 0
                time.sleep(wait or 8 * (attempt + 1))
                continue
            return e.code, b""
        except Exception as e:  # timeouts, DNS, resets
            last = e
            time.sleep(1.5)
    raise last


def get_json(url, headers=None):
    code, body = http(url, headers)
    if code != 200:
        return code, None
    try:
        return code, json.loads(body.decode("utf-8", "replace"))
    except Exception:
        return code, None


def strip_html(s):
    if not s:
        return ""
    s = re.sub(r"<[^>]+>", " ", s)
    return re.sub(r"\s+", " ", html.unescape(s)).strip()


def term_re(terms):
    parts = [r"(?<![a-z0-9])" + re.escape(t.lower().strip()) + r"(?![a-z0-9])" for t in terms if t.strip()]
    return re.compile("|".join(parts)) if parts else None


RE_TITLE_INC = term_re(CFG["title_include"])
RE_TITLE_GEN = term_re(CFG["title_generic"])
RE_TITLE_HARD = term_re(CFG["title_hard_exclude"])
RE_TITLE_SOFT = term_re(CFG["title_soft_exclude"])
RE_COMPANY_EXC = term_re(CFG["company_exclude"])
RE_REMOTE_DE = re.compile("|".join(CFG["remote_germany_phrases"]))
RE_STACK = term_re(CFG["description_stack"])
RE_ANGULAR = term_re(CFG["description_exclude_if_no_react"])
RE_REMOTE = term_re(CFG["remote_words"])
RE_OK_REGION = term_re(CFG["remote_ok_regions"])
RE_BAD_REGION = term_re(CFG["remote_bad_regions"])
RE_NRW = term_re(CFG["nrw_places"])
RE_DE = term_re(CFG["germany_words"])
RE_HYBRID = term_re(["hybrid"])
RE_RELOC = term_re((CFG.get("relocation_cities") or {}).get("words", []) or ["(no relocation cities)"])


def parse_date(v):
    if v in (None, ""):
        return None
    try:
        if isinstance(v, (int, float)):
            v = v / 1000 if v > 1e11 else v
            return dt.datetime.fromtimestamp(v, dt.timezone.utc)
        s = str(v).strip().replace("Z", "+00:00")
        if re.fullmatch(r"\d{4}-\d{2}-\d{2}", s):
            return dt.datetime.fromisoformat(s).replace(tzinfo=dt.timezone.utc)
        d = dt.datetime.fromisoformat(s)
        return d if d.tzinfo else d.replace(tzinfo=dt.timezone.utc)
    except Exception:
        for fmt in ("%a, %d %b %Y %H:%M:%S %z", "%a, %d %b %Y %H:%M:%S GMT", "%Y-%m-%d %H:%M:%S", "%d.%m.%Y"):
            try:
                d = dt.datetime.strptime(str(v), fmt)
                return d if d.tzinfo else d.replace(tzinfo=dt.timezone.utc)
            except Exception:
                pass
    return None


# ---------------------------------------------------------------- filtering
def title_ok(title, desc):
    t = (title or "").lower()
    if RE_TITLE_HARD.search(t):
        return False, ""
    if RE_TITLE_SOFT.search(t) and not re.search(r"full[\s-]?stack|frontend|front-end|react", t):
        return False, ""
    d = (desc or "").lower()
    if RE_TITLE_INC.search(t):
        return True, "title"
    if RE_TITLE_GEN.search(t) and d and RE_STACK.search(d):
        if RE_ANGULAR.search(d) and not re.search(r"(?<![a-z])react(?![a-z])", d):
            return False, ""
        return True, "generic+stack"
    return False, ""


HOME = (51.4556, 7.0116)  # Essen
def km_from_home(lat, lon):
    try:
        lat, lon = float(lat), float(lon)
    except (TypeError, ValueError):
        return None
    if not (-90 <= lat <= 90 and -180 <= lon <= 180) or (lat == 0 and lon == 0):
        return None
    from math import radians, sin, cos, asin, sqrt
    a = sin(radians(lat - HOME[0]) / 2) ** 2 + cos(radians(HOME[0])) * cos(radians(lat)) * sin(radians(lon - HOME[1]) / 2) ** 2
    return 6371 * 2 * asin(sqrt(a))


REMOTE_BOARDS = ("remoteok", "remotive", "jobicy", "himalayas", "weworkremotely", "hn", "workingnomads")


def location_ok(loc_text, remote_flag=None, desc="", source="", dist=None):
    """Return (ok, label). Generous pre-filter; Claude makes the final call."""
    l = (loc_text or "").lower()
    d = (desc or "").lower()
    if dist is not None and dist <= CFG.get("max_km", 62):
        return True, f"NRW ~{round(dist)} km"
    if RE_NRW.search(l) and dist is None:  # with coordinates, distance decides instead of the place name
        return True, "NRW"
    remoteish = bool(remote_flag) or bool(RE_REMOTE.search(l))
    m_reloc = RE_RELOC.search(l)
    if m_reloc and not (remoteish and (RE_OK_REGION.search(l) or RE_DE.search(l))):
        # Riadh, 14 Dec 2026: office in a relocation city (Hamburg, Berlin, Frankfurt) is OK without remote
        return True, "relocate:" + m_reloc.group(0).strip()
    if remoteish:
        if RE_BAD_REGION.search(l) and not (RE_OK_REGION.search(l) or RE_DE.search(l)):
            return False, ""
        if RE_OK_REGION.search(l) or RE_DE.search(l):
            return True, "remote"
        if l.strip() in ("", "remote") and source not in REMOTE_BOARDS:
            return True, "remote"
        return False, ""
    # German office city, but the description says remote is possible
    if RE_DE.search(l) and d and RE_REMOTE_DE.search(d):
        return True, "DE+remote-in-text"
    return False, ""


def fresh(date):
    if date is None:
        return True
    return (NOW - date).days <= CFG["maxAgeDays"]


def salary_floor_fail(max_eur):
    return max_eur is not None and max_eur < CFG["salary_floor_eur"]


# ---------------------------------------------------------------- record
def rec(source, key, company, title, url, location, posted=None, remote=None, salary="", salary_max=None,
        desc="", employment="", industry="", ats=""):
    return {
        "id": f"{source}:{key}",
        "company": (company or "").strip(),
        "title": (title or "").strip(),
        "url": url,
        "location": (location or "").strip()[:200],
        "remote": remote,
        "postedAt": posted.strftime("%Y-%m-%d") if posted else "",
        "salary": salary or "",
        "salaryMax": salary_max,
        "employment": employment or "",
        "industry": industry or "",
        "source": source,
        "ats": ats or source,
        "_desc": desc or "",
    }


FUNNEL = {}
NEAR_MISS = []


def _drop(reason, r=None):
    FUNNEL[reason] = FUNNEL.get(reason, 0) + 1
    if r is not None and reason == "location" and len(NEAR_MISS) < 400:
        NEAR_MISS.append({"company": r["company"], "title": r["title"], "location": r["location"][:120],
                          "remote": r["remote"], "source": r["source"], "url": r["url"]})
    return None


def accept(r, loc_extra=""):
    ok_t, why_t = title_ok(r["title"], r["_desc"])
    if not ok_t:
        return _drop("title")
    if RE_COMPANY_EXC.search((r["company"] or "").lower()):
        return _drop("company")
    dist = r.get("_km")
    ok_l, why_l = location_ok(r["location"] + " " + loc_extra, r["remote"], r["_desc"], r["source"], dist)
    if dist is not None:
        r["kmFromEssen"] = round(dist)
    if not ok_l:
        return _drop("location", r)
    if not fresh(parse_date(r["postedAt"])):
        return _drop("too_old")
    if salary_floor_fail(r.get("salaryMax")):
        return _drop("salary")
    emp = (r.get("employment") or "").lower()
    if re.search(r"\bintern(ship)?\b|\bcontract(or)?\b|freelanc|temporary|part[- ]?time|werkstudent|(?<!un)befristet", emp):
        return _drop("employment")
    d = r["_desc"].lower()
    r["stackHits"] = sorted(set(m.group(0) for m in RE_STACK.finditer(d)))[:6] if d else []
    r["match"] = f"{why_t}; {why_l}"
    r["facts"] = key_facts(r["_desc"])
    r["remoteProof"] = remote_proof(r["_desc"], r["location"])
    FUNNEL["passed"] = FUNNEL.get("passed", 0) + 1
    return r


RE_FACT = re.compile(r"remote|home ?office|hybrid|office|büro|vor ort|on-?site|days? (a|per) week|tage|€|eur|salary|gehalt|"
                     r"compensation|vergütung|unbefristet|permanent|english|deutsch|german|react|typescript|node|expo|years", re.I)


RE_PROOF = re.compile(r"remote|home ?office|home-office|mobiles? arbeit|telearbeit|hybrid|vor ort|on-?site|in[- ]office|"
                      r"office days?|tage? (im|pro|in der)|days? (a|per) (week|month)|präsenz|büro|ortsunabhängig|"
                      r"anywhere|work from|deutschlandweit|bundesweit", re.I)


def remote_proof(desc, loc=""):
    """The sentences that say where/how the work happens, so the hunt can apply the location rule without
    opening the posting (e.g. 'Fully remote within Germany', '2 Tage pro Woche im Büro Köln')."""
    if not desc:
        return ""
    sents = re.split(r"(?<=[.!?•·])\s+|\s{2,}", desc)
    picked, total = [], 0
    for s in sents:
        s = s.strip()
        if 10 < len(s) < 300 and RE_PROOF.search(s) and s not in picked:
            picked.append(s)
            total += len(s)
            if total > 450:
                break
    return " | ".join(picked)[:500]


def key_facts(desc, limit=700):
    """Short excerpt of the sentences that matter for the decision (remote rule, office days, salary, language, stack)."""
    if not desc:
        return ""
    sents = re.split(r"(?<=[.!?•·])\s+|\s{2,}", desc)
    picked, total = [], 0
    for s in sents:
        s = s.strip()
        if 15 < len(s) < 260 and RE_FACT.search(s) and s not in picked:
            picked.append(s)
            total += len(s)
            if total > limit:
                break
    return " | ".join(picked)[:limit]


# ---------------------------------------------------------------- company ATS fetchers
def ashby(c):
    code, j = get_json(f"https://api.ashbyhq.com/posting-api/job-board/{c['slug']}?includeCompensation=true")
    if j is None:
        raise RuntimeError(f"HTTP {code}")
    out = []
    for x in j.get("jobs", []):
        if x.get("isListed") is False:
            continue
        locs = [x.get("location") or ""] + [s.get("location", "") for s in (x.get("secondaryLocations") or [])]
        addr = ((x.get("address") or {}).get("postalAddress") or {})
        locs.append(addr.get("addressCountry") or "")
        remote = x.get("isRemote") or (x.get("workplaceType") or "").lower() == "remote"
        comp = x.get("compensation") or {}
        smax = None
        for t in comp.get("compensationTiers") or []:
            for cpt in t.get("components") or []:
                if cpt.get("compensationType") == "Salary" and (cpt.get("currencyCode") in ("EUR", None)):
                    smax = cpt.get("maxValue") or smax
        out.append(rec("ashby", f"{c['slug']}:{x.get('id')}", c["name"], x.get("title"), x.get("jobUrl"),
                       " / ".join(l for l in locs if l), parse_date(x.get("publishedAt")), remote,
                       comp.get("compensationTierSummary") or comp.get("scrapeableCompensationSalarySummary") or "",
                       smax, (x.get("descriptionPlain") or "")[:6000], x.get("employmentType") or "",
                       c.get("industry", ""), "ashby"))
    return out


def greenhouse(c):
    host = "boards-api.eu.greenhouse.io" if c.get("eu") else "boards-api.greenhouse.io"
    code, j = get_json(f"https://{host}/v1/boards/{c['slug']}/jobs?content=true")
    if j is None:
        raise RuntimeError(f"HTTP {code}")
    out = []
    for x in j.get("jobs", []):
        offices = " / ".join(o.get("name", "") for o in (x.get("offices") or []))
        loc = ((x.get("location") or {}).get("name") or "") + (" / " + offices if offices else "")
        desc = strip_html(html.unescape(x.get("content") or ""))[:6000]
        posted = parse_date(x.get("first_published") or x.get("updated_at"))
        out.append(rec("greenhouse", f"{c['slug']}:{x.get('id')}", c["name"], x.get("title"), x.get("absolute_url"),
                       loc, posted, None, "", None, desc, "", c.get("industry", ""), "greenhouse"))
    return out


def lever(c):
    host = "api.eu.lever.co" if c.get("eu") else "api.lever.co"
    code, j = get_json(f"https://{host}/v0/postings/{c['slug']}?mode=json")
    if j is None or not isinstance(j, list):
        raise RuntimeError(f"HTTP {code}")
    out = []
    for x in j:
        cat = x.get("categories") or {}
        loc = " / ".join([cat.get("location") or ""] + (cat.get("allLocations") or []))
        remote = (x.get("workplaceType") or "").lower() == "remote"
        sr = x.get("salaryRange") or {}
        smax = sr.get("max") if (sr.get("currency") in ("EUR", None)) else None
        sal = f"{sr.get('min')}–{sr.get('max')} {sr.get('currency','')}" if sr else ""
        out.append(rec("lever", f"{c['slug']}:{x.get('id')}", c["name"], x.get("text"), x.get("hostedUrl"), loc,
                       parse_date(x.get("createdAt")), remote, sal, smax,
                       (x.get("descriptionPlain") or "")[:6000], cat.get("commitment") or "",
                       c.get("industry", ""), "lever"))
    return out


# Personio rate-limits (HTTP 429) when many boards are fetched at once from one IP.
# Since 18 Nov 2026 almost every Personio board failed that way, so: at most 2 calls at a time,
# a short pause after each, and retries with back-off.
SLOW_ATS = {"personio": threading.Semaphore(2), "workable": threading.Semaphore(2)}
RATE_LIMITED = {"personio": 0}


def slow_http(ats, url, pause=0.6):
    with SLOW_ATS[ats]:
        code, body = http(url, retries=3)
        time.sleep(pause)
    if code == 429:
        RATE_LIMITED[ats] = RATE_LIMITED.get(ats, 0) + 1
    return code, body


def personio(c):
    last = None
    for tld in ([c["tld"]] if c.get("tld") else ["de", "com"]):
        code, body = slow_http("personio", f"https://{c['slug']}.jobs.personio.{tld}/xml?language=en")
        if code == 429:
            raise RuntimeError("HTTP 429")
        if code != 200 or not body.strip().startswith(b"<"):
            last = f"HTTP {code}"
            continue
        root = ET.fromstring(body)
        out = []
        for p in root.iter("position"):
            g = lambda k: (p.findtext(k) or "").strip()
            pid = g("id")
            offices = [g("office")] + [o.text or "" for o in p.iter("additionalOffice")]
            desc = " ".join(strip_html(v.findtext("value") or "") for v in p.iter("jobDescription"))[:6000]
            sched = g("schedule")
            out.append(rec("personio", f"{c['slug']}:{pid}", c["name"], g("name"),
                           f"https://{c['slug']}.jobs.personio.{tld}/job/{pid}?language=en",
                           " / ".join(o for o in offices if o), parse_date(g("createdAt")), None, "", None,
                           desc, (g("employmentType") + " " + sched).strip(), c.get("industry", ""), "personio"))
        return out
    raise RuntimeError(last or "no feed")


def recruitee(c):
    base = c.get("base") or f"https://{c['slug']}.recruitee.com"
    code, j = get_json(f"{base}/api/offers/")
    if j is None:
        raise RuntimeError(f"HTTP {code}")
    out = []
    for x in j.get("offers", []):
        loc = " / ".join(filter(None, [x.get("location") or "", x.get("city") or "", x.get("country") or ""]))
        remote = bool(x.get("remote")) or "remote" in (x.get("location") or "").lower()
        desc = strip_html((x.get("description") or "") + " " + (x.get("requirements") or ""))[:6000]
        out.append(rec("recruitee", f"{c['slug']}:{x.get('id')}", c["name"], x.get("title"), x.get("careers_url"), loc,
                       parse_date(x.get("published_at") or x.get("created_at")), remote, "", None, desc,
                       x.get("employment_type_code") or "", c.get("industry", ""), "recruitee"))
    return out


def workable(c):
    code, body = slow_http("workable", f"https://apply.workable.com/api/v1/widget/accounts/{c['slug']}?details=true", 0.4)
    try:
        j = json.loads(body.decode("utf-8", "replace")) if code == 200 else None
    except Exception:
        j = None
    if j is None:
        raise RuntimeError(f"HTTP {code}")
    out = []
    for x in j.get("jobs", []):
        loc = " / ".join(filter(None, [x.get("city"), x.get("state"), x.get("country")]))
        remote = bool(x.get("telecommuting"))
        out.append(rec("workable", f"{c['slug']}:{x.get('shortcode')}", c["name"], x.get("title"),
                       x.get("url") or x.get("shortlink"), loc, parse_date(x.get("published_on") or x.get("created_at")),
                       remote, "", None, strip_html(x.get("description") or "")[:6000], x.get("employment_type") or "",
                       c.get("industry", ""), "workable"))
    return out


def smartrecruiters(c):
    out, offset = [], 0
    while offset < 500:
        code, j = get_json(f"https://api.smartrecruiters.com/v1/companies/{c['slug']}/postings?limit=100&offset={offset}")
        if j is None:
            if offset == 0:
                raise RuntimeError(f"HTTP {code}")
            break
        items = j.get("content", [])
        for x in items:
            lo = x.get("location") or {}
            loc = " / ".join(filter(None, [lo.get("city"), lo.get("region"), lo.get("country")]))
            remote = bool(lo.get("remote"))
            out.append(rec("smartrecruiters", f"{c['slug']}:{x.get('id')}", c["name"], x.get("name"),
                           f"https://jobs.smartrecruiters.com/{c['slug']}/{x.get('id')}", loc,
                           parse_date(x.get("releasedDate")), remote, "", None, "",
                           ((x.get("typeOfEmployment") or {}).get("label") or ""), c.get("industry", ""),
                           "smartrecruiters"))
        if len(items) < 100:
            break
        offset += 100
    return out


FETCHERS = {"ashby": ashby, "greenhouse": greenhouse, "lever": lever, "personio": personio,
            "recruitee": recruitee, "workable": workable, "smartrecruiters": smartrecruiters}


# ---------------------------------------------------------------- job boards / public APIs
def _ba_items(j):
    """The job list in a Bundesagentur response. The key has changed between API versions
    ('stellenangebote' in v4, 'ergebnisliste' in v6), so search for the first list of job-like objects."""
    def walk(o, depth=0):
        if depth > 4:
            return None
        if isinstance(o, list):
            if o and all(isinstance(x, dict) for x in o[:3]):
                return o
            return None
        if isinstance(o, dict):
            for k in ("stellenangebote", "ergebnisliste", "ergebnisse", "jobs", "content", "items", "treffer"):
                if k in o:
                    r = walk(o[k], depth + 1)
                    if r:
                        return r
            for k, v in o.items():
                if k in ("facetten",):
                    continue
                r = walk(v, depth + 1)
                if r:
                    return r
        return None
    return walk(j) or []


def _flat(o, prefix="", out=None):
    """Flatten nested dicts/lists into {"a.b.0.c": value} so fields can be found by name."""
    out = {} if out is None else out
    if isinstance(o, dict):
        for k, v in o.items():
            _flat(v, f"{prefix}{k}.", out)
    elif isinstance(o, list):
        for i, v in enumerate(o[:3]):
            _flat(v, f"{prefix}{i}.", out)
    elif o not in (None, ""):
        out[prefix[:-1]] = o
    return out


def _pick(flat, *patterns):
    for pat in patterns:
        rx = re.compile(pat, re.I)
        for k, v in flat.items():
            if rx.search(k) and isinstance(v, (str, int, float)) and str(v).strip():
                return str(v).strip()
    return ""


def _ba_job(x):
    f = _flat(x)
    return {
        "ref": _pick(f, r"(^|\.)refnr$", r"referenznummer$", r"hashid$", r"(^|\.)id$"),
        "title": _pick(f, r"(^|\.)titel$", r"stellenangebotstitel$", r"stellenbezeichnung$", r"jobtitel$", r"titel$", r"(^|\.)beruf$"),
        "beruf": _pick(f, r"(^|\.)beruf$", r"berufsbezeichnung"),
        "employer": _pick(f, r"(^|\.)arbeitgeber$", r"arbeitgebername$", r"arbeitgeber.*name$", r"firma", r"unternehmen"),
        "city": _pick(f, r"arbeitsorte?\.(0\.)?ort$", r"(^|\.)ort$"),
        "region": _pick(f, r"arbeitsorte?\.(0\.)?region$", r"(^|\.)region$"),
        "date": _pick(f, r"aktuelleveroeffentlichungsdatum$", r"veroeffentlich", r"modifikationstimestamp$", r"eintrittsdatum$"),
        "url": _pick(f, r"externeurl$", r"(^|\.)url$"),
        "lat": _pick(f, r"stellenlokationen\.0\.breite$", r"koordinaten\.lat$", r"(^|\.)breite$"),
        "lon": _pick(f, r"stellenlokationen\.0\.laenge$", r"koordinaten\.lon$", r"(^|\.)laenge$"),
    }


def arbeitsagentur():
    """Bundesagentur für Arbeit (largest German job database). Only permanent employment, no temp agencies."""
    a = CFG["arbeitsagentur"]
    H = {"X-API-Key": "jobboerse-jobsuche"}
    base, tries = None, []
    for cand in ("https://rest.arbeitsagentur.de/jobboerse/jobsuche-service/pc/v6/jobs",
                 "https://rest.arbeitsagentur.de/jobboerse/jobsuche-service/pc/v4/app/jobs",
                 "https://rest.arbeitsagentur.de/jobboerse/jobsuche-service/pc/v4/jobs"):
        code, j = get_json(cand + "?was=React&size=5&angebotsart=1", H)
        tries.append(f"{cand.split('service/')[1]} -> {code}, {len(_ba_items(j))} items, max={j.get('maxErgebnisse') if isinstance(j, dict) else None}, keys={list(j)[:6] if isinstance(j, dict) else None}")
        if j is not None and _ba_items(j):
            first = _ba_items(j)[0]
            STATUS["arbeitsagentur_sample"] = {"keys": sorted(_flat(first))[:40], "parsed": _ba_job(first)}
            base = cand
            break
    STATUS["arbeitsagentur_tries"] = tries
    if base is None:
        raise RuntimeError("no endpoint returned jobs: " + " | ".join(tries))
    searches = []
    for generic, qs in ((False, a["queries"]), (True, a.get("generic_queries", []))):
        for q in qs:
            common = {"was": q, "angebotsart": 1, "befristung": 2, "pav": "false", "zeitarbeit": "false",
                      "veroeffentlichtseit": a["veroeffentlichtseit"], "size": 50}
            for place in a["places"]:
                searches.append((generic, dict(common, wo=place["wo"], umkreis=place["umkreis"])))
            if a.get("nationwide_homeoffice"):
                searches.append((generic, dict(common, arbeitszeit="ho")))
    out, errors, seen_refs = [], 0, set()
    for generic, params in searches:
        ho = params.get("arbeitszeit") == "ho"
        for page in range(1, a.get("pages", 3) + 1):
            code, j = get_json(base + "?" + urllib.parse.urlencode(dict(params, page=page)), H)
            items = _ba_items(j)
            if j is None:
                errors += 1
                break
            for x in items:
                b = _ba_job(x)
                if not b["ref"] or not b["title"] or b["ref"] in seen_refs:
                    continue
                seen_refs.add(b["ref"])
                loc = " / ".join(filter(None, [b["city"], b["region"], "Deutschland"])) + (" / Homeoffice" if ho else "")
                url = b["url"] or f"https://www.arbeitsagentur.de/jobsuche/jobdetail/{b['ref']}"
                # Specific searches (React, TypeScript…): the search term is the stack signal until the
                # details call below replaces it with the real description. Generic searches carry none.
                desc = f"{b['beruf']} {'' if generic else params['was']}".strip()
                r = rec("arbeitsagentur", b["ref"], b["employer"], b["title"], url, loc, parse_date(b["date"]),
                        True if ho else None, "", None, desc, "unbefristet", "", "arbeitsagentur")
                r["_generic"] = generic
                r["_km"] = km_from_home(b.get("lat"), b.get("lon"))
                out.append(r)
            if len(items) < params["size"]:
                break
            time.sleep(0.25)
    if not out and errors:
        raise RuntimeError(f"{errors} searches failed")
    details = ba_details(out, H, a.get("detail_limit", 300))
    STATUS["arbeitsagentur_searches"] = {"searches": len(searches), "failed": errors, "jobs": len(out), "details": details}
    return out


def enrich_adzuna(raw, limit):
    """Adzuna's API gives only a short snippet. For promising Adzuna jobs (title fits, NRW or nationwide
    home office), open the ad page (it redirects to the employer's posting when there is one) and keep its
    text, so the remote / office-day sentence and the stack can be checked like for company feeds."""
    cand = []
    for r in raw:
        if r["source"] not in ("adzuna", "jooble", "careerjet"):
            continue
        t = (r["title"] or "").lower()
        if RE_TITLE_HARD.search(t) or RE_COMPANY_EXC.search((r["company"] or "").lower()):
            continue
        if not (RE_TITLE_INC.search(t) or RE_TITLE_GEN.search(t)):
            continue
        l = (r["location"] or "").lower()
        near = r.get("_km") is not None and r["_km"] <= CFG.get("max_km", 62)
        if not (near or RE_NRW.search(l) or "homeoffice" in l):
            continue
        cand.append(r)
    near = lambda r: (r.get("_km") is not None and r["_km"] <= CFG.get("max_km", 62)) or bool(RE_NRW.search(r["location"].lower()))
    cand.sort(key=lambda r: (not near(r), not bool(RE_TITLE_INC.search(r["title"].lower()))))
    cand = cand[:limit]

    def one(r):
        try:
            code, body = http(r["url"], {"Accept": "text/html,application/xhtml+xml"}, timeout=20, retries=0)
        except Exception:
            return r, ""
        if code != 200 or not body:
            return r, ""
        txt = body.decode("utf-8", "replace")
        txt = re.sub(r"(?is)<(script|style|noscript|svg|header|footer|nav)[^>]*>.*?</\1>", " ", txt)
        return r, strip_html(txt)[:8000]
    ok = 0
    with cf.ThreadPoolExecutor(8) as ex:
        for r, text in ex.map(one, cand):
            if len(text) > 400:
                r["_desc"] = (text + " " + r["_desc"]).strip()[:8000]
                ok += 1
    STATUS["adzuna_pages"] = {"tried": len(cand), "ok": ok}


def _ba_detail_text(j):
    f = _flat(j)
    parts = [str(v) for k, v in f.items()
             if re.search(r"beschreibung|aufgaben|anforderung|arbeitgeberdarstellung|profil|angebot$", k, re.I)
             and isinstance(v, str) and len(v) > 40]
    extra = [str(v) for k, v in f.items() if re.search(r"arbeitszeit|homeoffice|telearbeit|befristung|verguetung|gehalt", k, re.I)]
    return strip_html(" ".join(parts + extra))[:6000]


def ba_details(jobs, H, limit):
    """Fetch the full description for promising Bundesagentur jobs (title could fit), so the stack check
    and remote/office-day facts work like for company feeds. Generic-title jobs without React/TS etc. in
    the description are dropped later by the normal title filter."""
    cand = []
    for r in jobs:
        t = (r["title"] or "").lower()
        if RE_TITLE_HARD.search(t):
            continue
        if RE_TITLE_INC.search(t) or RE_TITLE_GEN.search(t):
            cand.append(r)
    cand.sort(key=lambda r: (r.get("_generic", False), not bool(RE_TITLE_INC.search((r["title"] or "").lower()))))
    cand = cand[:limit]
    import base64

    def one(r):
        ref = r["id"].split(":", 1)[1]
        enc = base64.b64encode(ref.encode()).decode()
        for path in ("pc/v4/jobdetails/", "pc/v3/jobdetails/"):
            code, j = get_json("https://rest.arbeitsagentur.de/jobboerse/jobsuche-service/" + path + enc, H)
            if j:
                return r, _ba_detail_text(j)
        return r, ""
    ok = 0
    with cf.ThreadPoolExecutor(8) as ex:
        for r, text in ex.map(one, cand):
            if text:
                r["_desc"] = (text + " " + r["_desc"]).strip()[:6000]
                ok += 1
    return {"tried": len(cand), "ok": ok}


def arbeitnow():
    out = []
    for page in range(1, CFG["boards"]["arbeitnow_pages"] + 1):
        code, j = get_json(f"https://www.arbeitnow.com/api/job-board-api?page={page}")
        if j is None:
            if page == 1:
                raise RuntimeError(f"HTTP {code}")
            break
        for x in j.get("data", []):
            out.append(rec("arbeitnow", x.get("slug"), x.get("company_name"), x.get("title"), x.get("url"),
                           x.get("location") or "",
                           parse_date(x.get("created_at")), bool(x.get("remote")), "", None,
                           strip_html(x.get("description") or "")[:6000], " ".join(x.get("job_types") or []),
                           "", "arbeitnow"))
        if not j.get("links", {}).get("next"):
            break
    return out


def remotive():
    out = []
    for s in CFG["boards"]["remotive_searches"]:
        code, j = get_json("https://remotive.com/api/remote-jobs?" + urllib.parse.urlencode({"search": s, "limit": 100}))
        if j is None:
            raise RuntimeError(f"HTTP {code}")
        for x in j.get("jobs", []):
            out.append(rec("remotive", x.get("id"), x.get("company_name"), x.get("title"), x.get("url"),
                           x.get("candidate_required_location") or "", parse_date(x.get("publication_date")), True,
                           x.get("salary") or "", None, strip_html(x.get("description") or "")[:6000],
                           x.get("job_type") or "", "", "remotive"))
    return out


def jobicy():
    out = []
    for tag in CFG["boards"]["jobicy_tags"]:
        for geo in ("germany", "europe", "emea"):
            code, j = get_json(f"https://jobicy.com/api/v2/remote-jobs?count=50&geo={geo}&tag={tag}")
            if j is None:
                continue
            for x in j.get("jobs", []):
                geo_txt = x.get("jobGeo") or ""
                out.append(rec("jobicy", x.get("id"), x.get("companyName"), x.get("jobTitle"), x.get("url"),
                               geo_txt, parse_date(x.get("pubDate")), True,
                               f"{x.get('annualSalaryMin','')}–{x.get('annualSalaryMax','')} {x.get('salaryCurrency','')}".strip("– ")
                               if x.get("annualSalaryMax") else "",
                               x.get("annualSalaryMax") if x.get("salaryCurrency") == "EUR" else None,
                               strip_html(x.get("jobDescription") or x.get("jobExcerpt") or "")[:6000],
                               " ".join(x.get("jobType") or []) if isinstance(x.get("jobType"), list) else (x.get("jobType") or ""),
                               "", "jobicy"))
    if not out:
        raise RuntimeError("no results")
    return out


def remoteok():
    code, j = get_json("https://remoteok.com/api")
    if not isinstance(j, list):
        raise RuntimeError(f"HTTP {code}")
    out = []
    for x in j[1:]:
        out.append(rec("remoteok", x.get("id"), x.get("company"), x.get("position"), x.get("url"),
                       x.get("location") or "", parse_date(x.get("date")), True,
                       f"{x.get('salary_min','')}–{x.get('salary_max','')} USD" if x.get("salary_max") else "", None,
                       strip_html(x.get("description") or "")[:6000] + " " + " ".join(x.get("tags") or []), "",
                       "", "remoteok"))
    return out


def himalayas():
    out = []
    for page in range(CFG["boards"]["himalayas_pages"]):
        code, j = get_json(f"https://himalayas.app/jobs/api?limit=20&offset={page*20}")
        if j is None:
            if page == 0:
                raise RuntimeError(f"HTTP {code}")
            break
        jobs = j.get("jobs", [])
        for x in jobs:
            locs = x.get("locationRestrictions") or []
            loc = " / ".join(locs) if locs else "Worldwide"
            out.append(rec("himalayas", x.get("guid") or x.get("applicationLink"), x.get("companyName"), x.get("title"),
                           x.get("applicationLink") or x.get("guid"), loc, parse_date(x.get("pubDate")), True,
                           "", None, strip_html(x.get("description") or x.get("excerpt") or "")[:6000],
                           x.get("employmentType") or "", "", "himalayas"))
        if len(jobs) < 20:
            break
    return out


def adzuna():
    """Adzuna aggregates many German job sites. Needs free keys (GitHub secrets ADZUNA_APP_ID / ADZUNA_APP_KEY).
    Free plan: 25 calls/min, 250/day, 1000/week, 2500/month. Each run uses a small budget and works through
    the search list in rotation (least recently run first), so repeated runs cover new ground."""
    aid, akey = os.environ.get("ADZUNA_APP_ID"), os.environ.get("ADZUNA_APP_KEY")
    if not aid or not akey:
        raise RuntimeError("no API key set (optional)")
    cfg = CFG["adzuna"]
    st = load("data/adzuna_state.json", {"calls": {}, "lastDone": {}})
    calls = {d: n for d, n in st.get("calls", {}).items() if (NOW - parse_date(d)).days < 31}
    used = lambda days: sum(n for d, n in calls.items() if (NOW - parse_date(d)).days < days)
    budget = max(0, min(cfg["calls_per_run"], cfg["max_per_day"] - used(1),
                        cfg["max_per_week"] - used(7), cfg["max_per_month"] - used(30)))
    searches = []
    for what in cfg["queries"]:
        for place in cfg["places"]:
            searches.append((what, place["where"], place["distance"]))
        searches.append((what, "", 0))  # Germany-wide, remote/home office only
    last = st.get("lastDone", {})
    searches.sort(key=lambda t: last.get("|".join(map(str, t)), ""))
    out, made, done = [], 0, 0
    for what, where, dist in searches:
        if made >= budget:
            break
        key = "|".join(map(str, (what, where, dist)))
        prev = parse_date(last.get(key))
        days_old = 7 if prev and (NOW - prev).days < 4 else 30
        ok_search = False
        for page in (1, 2, 3):
            if made >= budget:
                break
            params = {"app_id": aid, "app_key": akey, "what": what, "results_per_page": 50,
                      "max_days_old": days_old, "content-type": "application/json", "sort_by": "date"}
            if where:
                params.update(where=where, distance=dist)
            else:
                params["what_or"] = "remote homeoffice home-office"
            code, j = get_json(f"https://api.adzuna.com/v1/api/jobs/de/search/{page}?" + urllib.parse.urlencode(params))
            made += 1
            time.sleep(2.5)  # stay under 25 calls/minute
            if j is None:
                if code in (401, 403, 429):
                    budget = made  # limit reached or key problem: stop for this run
                    STATUS.setdefault("errors", {})["adzuna"] = f"HTTP {code} after {made} calls"
                break
            res = j.get("results", [])
            for x in res:
                area = [a for a in ((x.get("location") or {}).get("area") or [])[1:3] if isinstance(a, str)]
                loc = ((x.get("location") or {}).get("display_name") or "") + "".join(" / " + a for a in area) + " / Deutschland"
                desc = strip_html(x.get("description") or "")
                if not where or re.search(r"remote|home ?office|home-office|mobiles arbeiten", desc + " " + (x.get("title") or ""), re.I):
                    loc += " / Homeoffice"
                out.append(rec("adzuna", x.get("id"), (x.get("company") or {}).get("display_name"), x.get("title"),
                               x.get("redirect_url"), loc, parse_date(x.get("created")), None,
                               (f"{int(x['salary_min'])}–{int(x['salary_max'])} EUR" if x.get("salary_max") else ""),
                               x.get("salary_max") if x.get("salary_is_predicted") in ("0", 0) else None,
                               desc[:3000] + " " + what, (x.get("contract_type") or "") + " " + (x.get("contract_time") or ""),
                               "", "adzuna"))
                out[-1]["_km"] = km_from_home(x.get("latitude"), x.get("longitude"))
            ok_search = True
            if len(res) < 50:
                break
        if ok_search:
            last[key] = NOW.isoformat(timespec="seconds")
            done += 1
    calls[TODAY] = calls.get(TODAY, 0) + made
    save("data/adzuna_state.json", {"calls": calls, "lastDone": last})
    STATUS["adzuna_usage"] = {"callsThisRun": made, "searchesThisRun": done, "searchesTotal": len(searches),
                              "callsToday": used(1), "callsLast7Days": used(7)}
    if made == 0:
        raise RuntimeError("daily/weekly call budget used up — skipped this run")
    return out


def weworkremotely():
    """We Work Remotely RSS feeds (titles are 'Company: Role', region in its own tag)."""
    out = []
    for cat in CFG["boards"]["wwr_categories"]:
        code, body = http(f"https://weworkremotely.com/categories/{cat}.rss")
        if code != 200 or not body.strip():
            continue
        root = ET.fromstring(body)
        for it in root.iter("item"):
            g = lambda k: (it.findtext(k) or "").strip()
            company, _, title = g("title").partition(": ")
            if not title:
                company, title = "", g("title")
            region = " / ".join(filter(None, [g("region"), g("country"), g("state")]))
            out.append(rec("weworkremotely", g("guid") or g("link"), company, title, g("link"), region or "Remote",
                           parse_date(g("pubDate")), True, "", None, strip_html(g("description"))[:6000],
                           g("type"), "", "weworkremotely"))
    if not out:
        raise RuntimeError("no results")
    return out


RE_HN_ROLE = re.compile(r"engineer|developer|entwickler|frontend|front-end|full[- ]?stack|react|mobile|software", re.I)


def hn_hiring():
    """Hacker News 'Ask HN: Who is hiring?' (this month and last month). Companies post directly — no agencies."""
    code, j = get_json("https://hn.algolia.com/api/v1/search_by_date?tags=story,author_whoishiring&hitsPerPage=10")
    if j is None:
        raise RuntimeError(f"HTTP {code}")
    stories = [h for h in j.get("hits", []) if "who is hiring" in (h.get("title") or "").lower()][:2]
    out = []
    for st in stories:
        sid = st.get("objectID")
        for page in range(0, 3):
            code, c = get_json(f"https://hn.algolia.com/api/v1/search?tags=comment,story_{sid}&hitsPerPage=1000&page={page}")
            if c is None:
                break
            hits = c.get("hits", [])
            for h in hits:
                if str(h.get("parent_id")) != str(sid):
                    continue  # replies, not job posts
                raw = h.get("comment_text") or ""
                first = strip_html(re.split(r"<p>|\n", raw, 1)[0])
                parts = [p.strip() for p in first.split("|") if p.strip()]
                if len(parts) < 2:
                    continue
                company = parts[0][:80]
                roles = [p for p in parts[1:] if RE_HN_ROLE.search(p)]
                title = roles[0] if roles else ""
                if not title or len(title) > 160:
                    continue
                remote = bool(re.search(r"remote", first, re.I))
                out.append(rec("hn", h.get("objectID"), company, title,
                               f"https://news.ycombinator.com/item?id={h.get('objectID')}", first[:200],
                               parse_date(h.get("created_at")), remote, "", None, strip_html(raw)[:6000], first,
                               "", "hn"))
            if len(hits) < 1000:
                break
    return out


def workingnomads():
    code, j = get_json("https://www.workingnomads.com/api/exposed_jobs/")
    if not isinstance(j, list):
        raise RuntimeError(f"HTTP {code}")
    return [rec("workingnomads", x.get("url"), x.get("company_name"), x.get("title"), x.get("url"),
                x.get("location") or "", parse_date(x.get("pub_date")), True, "", None,
                strip_html(x.get("description") or "")[:6000] + " " + (" ".join(x["tags"]) if isinstance(x.get("tags"), list) else (x.get("tags") or "")),
                "", "", "workingnomads")
            for x in j]


def _salary_max_eur(txt):
    """Highest yearly EUR figure in a salary text like '€70.000 – 85.000' or '70k-85k EUR'; None if unclear."""
    t = (txt or "").lower().replace(".", "").replace(",", "")
    if not re.search(r"€|eur", t):
        return None
    nums = [int(n) * (1000 if k else 1) for n, k in re.findall(r"(\d{2,6})\s*(k)?", t)]
    nums = [n for n in nums if 20000 <= n <= 400000]
    return max(nums) if nums else None


def germantechjobs():
    """GermanTechJobs.de public XML job feed (German IT jobs, full descriptions, often salary)."""
    code, body = http("https://germantechjobs.de/job_feed.xml", {"Accept": "application/xml,text/xml"}, timeout=60)
    if code != 200 or not body.strip():
        raise RuntimeError(f"HTTP {code}")
    root = ET.fromstring(body)
    out = []
    for jb in root.iter("job"):
        g = lambda k: (jb.findtext(k) or "").strip()
        title = g("title") or g("name")
        company = g("company") or g("company-name")
        loc = " / ".join(filter(None, [g("city") or g("location"), g("region"), "Deutschland"]))
        desc = strip_html(g("description"))[:6000]
        remote = bool(re.search(r"\b(100 ?% )?remote\b|homeoffice|home office", (title + " " + g("location") + " " + desc[:1500]).lower()))
        sal = g("salary")
        out.append(rec("germantechjobs", jb.get("id") or g("id") or g("url"), company, title, g("url") or g("link"), loc,
                       parse_date(g("pubdate")), remote or None, sal, _salary_max_eur(sal), desc,
                       g("jobtype") or g("job-type"), "", "germantechjobs"))
    if not out:
        raise RuntimeError("feed empty")
    return out


def jooble():
    """Jooble job search engine (free API key by email from jooble.org/api/about; GitHub secret JOOBLE_KEY).
    The free key has a small request quota (HTTP 429 when used up), so each run makes at most
    jooble.calls_per_run calls and works through the search list in rotation."""
    key = os.environ.get("JOOBLE_KEY")
    if not key:
        raise RuntimeError("no API key set (optional)")
    cfg = CFG.get("jooble", {})
    combos = [(w, l) for w in cfg.get("queries", []) for l in cfg.get("locations", ["Essen", "Köln", "Deutschland"])]
    st = load("data/jooble_state.json", {"next": 0})
    start = st.get("next", 0) % max(1, len(combos))
    todo = (combos[start:] + combos[:start])[:cfg.get("calls_per_run", 10)]
    out, calls, limited = [], 0, False
    for what, where in todo:
        payload = json.dumps({"keywords": what + (" remote" if where == "Deutschland" else ""),
                              "location": where, "page": "1"}).encode()
        try:
            req = urllib.request.Request(f"https://jooble.org/api/{key}", data=payload,
                                         headers={"Content-Type": "application/json", "User-Agent": UA})
            with urllib.request.urlopen(req, timeout=25) as r:
                j = json.loads(r.read().decode("utf-8", "replace"))
        except urllib.error.HTTPError as e:
            calls += 1
            if e.code == 429:
                limited = True
                break
            j = None
        except Exception:
            j = None
        calls += 1
        for x in (j or {}).get("jobs") or []:
            loc = (x.get("location") or "") + " / Deutschland"
            snip = strip_html(x.get("snippet") or "")
            if where == "Deutschland" or re.search(r"remote|home ?office", snip + " " + (x.get("title") or ""), re.I):
                loc += " / Homeoffice"
            out.append(rec("jooble", x.get("id") or x.get("link"), x.get("company"), strip_html(x.get("title") or ""),
                           x.get("link"), loc, parse_date(x.get("updated")), None, x.get("salary") or "",
                           _salary_max_eur(x.get("salary")), snip + " " + what, x.get("type") or "", "", "jooble"))
        time.sleep(1.0)
    done = max(0, calls - (1 if limited else 0))
    save("data/jooble_state.json", {"next": (start + done) % max(1, len(combos))})
    STATUS["jooble_usage"] = {"calls": calls, "limited": limited}
    if limited and not out:
        raise RuntimeError("free request limit reached (HTTP 429) — retries next run")
    return out


def careerjet():
    """Careerjet job search engine, API v4 (key from careerjet.de partner account → API-Zugang;
    GitHub secret CAREERJET_AFFID or CAREERJET_KEY). Basic auth: key as user name, empty password."""
    import base64
    key = os.environ.get("CAREERJET_KEY") or os.environ.get("CAREERJET_AFFID")
    if not key:
        raise RuntimeError("no API key set (optional)")
    cfg = CFG.get("careerjet", {})
    try:
        _, ipb = http("https://api.ipify.org", timeout=10, retries=0)
        ip = ipb.decode().strip() or "127.0.0.1"
    except Exception:
        ip = "127.0.0.1"
    auth = {"Authorization": "Basic " + base64.b64encode((key.strip() + ":").encode()).decode(),
            "Referer": "https://riadhsouissi.vercel.app/"}
    out, errors = [], []
    for what in cfg.get("queries", []):
        for where in cfg.get("locations", ["Essen", "Köln"]):
            for page in (1, 2):
                params = {"locale_code": "de_DE", "keywords": what, "location": where, "radius": 40,
                          "user_ip": ip, "user_agent": "Mozilla/5.0 (X11; Linux x86_64) job-radar",
                          "page": page, "page_size": 100, "sort": "date", "contract_type": "p",
                          "work_hours": "f", "fragment_size": 1500}
                code, j = get_json("https://search.api.careerjet.net/v4/query?" + urllib.parse.urlencode(params), auth)
                if j is None:
                    errors.append(code)
                    if not out and len(errors) >= 3:
                        raise RuntimeError(f"HTTP {errors[:3]}")
                    break
                if j.get("type") != "JOBS":
                    break
                jobs = j.get("jobs") or []
                for x in jobs:
                    loc = (x.get("locations") or "") + " / Deutschland"
                    desc = strip_html(x.get("description") or "")
                    if re.search(r"remote|home ?office", desc + " " + (x.get("title") or ""), re.I):
                        loc += " / Homeoffice"
                    smax = None
                    if x.get("salary_currency_code") in ("EUR", None) and x.get("salary_type") == "Y":
                        try:
                            smax = float(x.get("salary_max")) or None
                        except Exception:
                            smax = None
                    out.append(rec("careerjet", x.get("url"), x.get("company"), x.get("title"), x.get("url"), loc,
                                   parse_date(x.get("date")), None, x.get("salary") or "", smax,
                                   desc + " " + what, "permanent", "", "careerjet"))
                if page >= int(j.get("pages") or 1):
                    break
                time.sleep(0.4)
    STATUS["careerjet_usage"] = {"jobs": len(out), "errors": errors[:5]}
    return out


# ---------------------------------------------------------------- LinkedIn + XING (public pages, no login)
# Added 22 Nov 2026: search LinkedIn and XING public job pages automatically.
# Only the public, logged-out search pages are read. No account, cookie or login is ever used.
BROWSER_H = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) "
                           "Chrome/124.0 Safari/537.36",
             "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
             "Accept-Language": "de-DE,de;q=0.9,en;q=0.8"}
SCRAPE_LOG = {}


def _log(src, key, inc=1):
    d = SCRAPE_LOG.setdefault(src, {})
    d[key] = d.get(key, 0) + inc


def _get_html(src, url, pause):
    if src in FREELANCE_SOURCES and time.time() > FL_STOP[0]:
        return 0, ""
    """Never let one slow page stop a whole source: a timeout counts as 'no answer' and the search goes on.
    After 4 pages in a row without an answer the site is treated as blocking for this run."""
    if SCRAPE_LOG.get(src, {}).get("_dead"):
        return 0, ""
    try:
        code, body = http(url, BROWSER_H, timeout=20, retries=1)
    except Exception as e:
        code, body = 0, b""
        _log(src, "timeouts")
        _log(src, "_miss_row")
        if SCRAPE_LOG[src]["_miss_row"] >= 4:
            _log(src, "_dead")
            _log(src, "gave_up_site_not_answering")
        time.sleep(pause)
        return code, ""
    SCRAPE_LOG.setdefault(src, {})["_miss_row"] = 0
    time.sleep(pause)
    _log(src, f"http_{code}")
    return code, body.decode("utf-8", "replace") if body else ""


def _jsonld_jobs(page):
    """schema.org JobPosting blocks (most public job pages carry them for Google)."""
    out = []
    for m in re.finditer(r'<script[^>]*type="application/ld\+json"[^>]*>(.*?)</script>', page, re.S):
        try:
            data = json.loads(html.unescape(m.group(1)).strip())
        except Exception:
            continue
        for d in (data if isinstance(data, list) else data.get("@graph", [data]) if isinstance(data, dict) else []):
            if isinstance(d, dict) and d.get("@type") == "JobPosting":
                out.append(d)
    return out


def _ld_location(d):
    locs = d.get("jobLocation") or []
    locs = locs if isinstance(locs, list) else [locs]
    parts = []
    for l in locs:
        a = (l or {}).get("address") or {}
        if isinstance(a, dict):
            parts.append(", ".join(filter(None, [a.get("addressLocality"), a.get("addressRegion"), a.get("addressCountry")
                                                 if isinstance(a.get("addressCountry"), str) else ""])))
    return " / ".join(p for p in parts if p)


def _ld_salary(d):
    bs = d.get("baseSalary") or {}
    v = bs.get("value") if isinstance(bs, dict) else None
    if isinstance(v, dict):
        mx = v.get("maxValue") or v.get("value")
        unit = (v.get("unitText") or "YEAR").upper()
        try:
            mx = float(mx)
            if unit == "MONTH":
                mx *= 12
            elif unit == "HOUR":
                mx *= 1800
            return f"{v.get('minValue', '')}–{v.get('maxValue', '')} {bs.get('currency', '')}/{unit.lower()}", int(mx)
        except Exception:
            pass
    return "", None


def linkedin(searches=None, src="linkedin", extra_q=None, detail_limit=None):
    """LinkedIn public (logged-out) job search: all result pages, then the public job page for promising jobs.
    27 Nov 2026: also used for freelance/contract searches (src "linkedin_freelance", extra_q {"f_JT": "C"})."""
    cfg = CFG.get("linkedin", {})
    pause = cfg.get("pause", 1.5)
    cards = {}
    for s in (searches if searches is not None else cfg.get("searches", [])):
        for start in range(0, cfg.get("max_per_search", 150), 25):
            q = {"keywords": s["keywords"], "location": s["location"], "f_TPR": cfg.get("f_TPR", "r604800"),
                 "start": start}
            if s.get("remote"):
                q["f_WT"] = "2"
            if s.get("distance"):
                q["distance"] = s["distance"]
            if s.get("geoId"):
                q["geoId"] = s["geoId"]
            if extra_q:
                q.update(extra_q)
            code, page = _get_html(src, "https://www.linkedin.com/jobs-guest/jobs/api/seeMoreJobPostings/search?"
                                   + urllib.parse.urlencode(q), pause)
            if code == 429:
                _log(src, "stopped_rate_limited")
                break
            if code != 200 or not page.strip():
                break
            found = 0
            for li in re.split(r"<li[\s>]", page)[1:]:
                m = re.search(r"jobPosting:(\d{6,})", li) or re.search(r"/jobs/view/[^\"?]*?(\d{8,})", li)
                if not m:
                    continue
                jid = m.group(1)
                found += 1
                if jid in cards:
                    continue
                g = lambda pat: strip_html((re.search(pat, li, re.S) or [None, ""])[1])
                cards[jid] = {"id": jid, "title": g(r'base-search-card__title[^>]*>(.*?)</h3>'),
                              "company": g(r'base-search-card__subtitle[^>]*>(.*?)</h4>'),
                              "location": g(r'job-search-card__location[^>]*>(.*?)</span>'),
                              "date": (re.search(r'datetime="([\d-]{10})"', li) or [None, ""])[1],
                              "remote": bool(s.get("remote"))}
            _log(src, "cards", found)
            if found < 5:
                break
    _log(src, "unique_jobs", len(cards))
    out, details = [], 0
    for c in cards.values():
        t = c["title"].lower()
        if src != "linkedin":  # freelance search: agencies are the normal senders, own title rules
            promising = fl_title_ok(t, "")
        else:
            promising = not RE_TITLE_HARD.search(t) and not RE_COMPANY_EXC.search(c["company"].lower()) and \
                (RE_TITLE_INC.search(t) or RE_TITLE_GEN.search(t))
        desc, emp, apply_url = "", "", ""
        if promising and details < (detail_limit or cfg.get("detail_limit", 120)):
            code, page = _get_html(src, f"https://www.linkedin.com/jobs-guest/jobs/api/jobPosting/{c['id']}", pause)
            details += 1
            if code == 429:
                _log(src, "details_rate_limited")
                details = 10 ** 6  # stop opening details this run
            elif code == 200:
                desc = strip_html((re.search(r'show-more-less-html__markup[^>]*>(.*?)</div>', page, re.S) or [None, ""])[1])[:6000]
                emp = strip_html((re.search(r'Employment type\s*</h3>\s*<span[^>]*>(.*?)</span>', page, re.S) or [None, ""])[1])
                a = re.search(r'id="applyUrl"[^>]*>\s*<!--"(.*?)"-->', page, re.S)
                if a:
                    u = html.unescape(a.group(1))
                    inner = urllib.parse.parse_qs(urllib.parse.urlparse(u).query).get("url")
                    apply_url = inner[0] if inner else ""
        if not promising:
            _log(src, "skipped_by_title_or_company")
        r = rec(src, c["id"], c["company"], c["title"], f"https://www.linkedin.com/jobs/view/{c['id']}/",
                c["location"] + (" (Remote)" if c["remote"] else ""), parse_date(c["date"]), c["remote"] or None,
                "", None, desc, emp, "", "linkedin")
        if apply_url:
            r["employerUrl"] = apply_url
        out.append(r)
    _log(src, "details_opened", min(details, (detail_limit or cfg.get("detail_limit", 120))))
    if not cards:
        raise RuntimeError(f"no jobs read: {SCRAPE_LOG.get(src)}")
    return out


def xing():
    """XING public (logged-out) job search, then each promising job's public page (schema.org JobPosting)."""
    cfg = CFG.get("xing", {})
    pause = cfg.get("pause", 1.2)
    slugs = {}
    for s in cfg.get("searches", []):
        for page_no in range(1, cfg.get("pages", 3) + 1):
            q = {"keywords": s["keywords"], "sort": "date"}
            if s.get("location"):
                q["location"] = s["location"]
                q["radius"] = s.get("radius", 50)
            if page_no > 1:
                q["page"] = page_no
            code, page = _get_html("xing", "https://www.xing.com/jobs/search?" + urllib.parse.urlencode(q), pause)
            if code != 200:
                break
            before = len(slugs)
            for m in re.finditer(r'(?:https://www\.xing\.com)?/jobs/([a-z0-9][a-z0-9-]*-(\d{6,}))(?=[\"?#/\\])', page):
                slugs.setdefault(m.group(2), {"slug": m.group(1), "remote": bool(s.get("remote"))})
            got = len(slugs) - before
            _log("xing", "links", got)
            if got == 0:
                break
    _log("xing", "unique_jobs", len(slugs))
    out, details = [], 0
    for jid, v in slugs.items():
        guess = v["slug"].rsplit("-", 1)[0].replace("-", " ")
        if RE_TITLE_HARD.search(guess) or not (RE_TITLE_INC.search(guess) or RE_TITLE_GEN.search(guess)
                                               or re.search(r"react|frontend|fullstack|full stack|typescript|javascript|web|app|software", guess)):
            _log("xing", "skipped_by_title")
            continue
        if details >= cfg.get("detail_limit", 120):
            break
        url = f"https://www.xing.com/jobs/{v['slug']}"
        code, page = _get_html("xing", url, pause)
        details += 1
        if code == 429:
            _log("xing", "details_rate_limited")
            break
        lds = _jsonld_jobs(page) if code == 200 else []
        if not lds:
            _log("xing", "no_jobposting_data")
            continue
        d = lds[0]
        org = d.get("hiringOrganization") or {}
        sal, salmax = _ld_salary(d)
        loc = _ld_location(d)
        remote = d.get("jobLocationType") == "TELECOMMUTE" or v["remote"]
        out.append(rec("xing", jid, org.get("name", "") if isinstance(org, dict) else str(org), html.unescape(d.get("title", "")),
                       url, loc + (" (Remote)" if remote else ""), parse_date(d.get("datePosted")), remote or None,
                       sal, salmax, strip_html(d.get("description", ""))[:6000],
                       d.get("employmentType") if isinstance(d.get("employmentType"), str) else " ".join(d.get("employmentType") or []),
                       "", "xing"))
    _log("xing", "details_opened", details)
    if not slugs:
        raise RuntimeError(f"no jobs read: {SCRAPE_LOG.get('xing')}")
    return out




def _slugify(t):
    t = t.lower().replace("ä", "ae").replace("ö", "oe").replace("ü", "ue").replace("ß", "ss").replace(".", "-")
    return re.sub(r"[^a-z0-9]+", "-", t).strip("-")


def stepstone():
    """StepStone public search (no login), then each promising job's public page (schema.org JobPosting)."""
    cfg = CFG.get("stepstone", {})
    pause = cfg.get("pause", 1.2)
    links = {}
    for s in cfg.get("searches", []):
        for page_no in range(1, cfg.get("pages", 3) + 1):
            path = f"https://www.stepstone.de/jobs/{_slugify(s['keywords'])}"
            if s.get("location"):
                path += f"/in-{_slugify(s['location'])}"
            q = {"radius": s.get("radius", 50), "sort": 2, "action": "sort_publish", "age": cfg.get("age", "age_7")}
            if s.get("remote"):
                q["wfh"] = 1
            if page_no > 1:
                q["page"] = page_no
            code, page = _get_html("stepstone", path + "?" + urllib.parse.urlencode(q), pause)
            if code != 200:
                _log("stepstone", f"search_failed_{code}")
                break
            before = len(links)
            for m in re.finditer(r'(?:https://www\.stepstone\.de)?/(stellenangebote--([^"\s?#<>]+?)--(\d{6,})-inline\.html)', page):
                links.setdefault(m.group(3), {"path": m.group(1), "slug": m.group(2), "remote": bool(s.get("remote"))})
            got = len(links) - before
            _log("stepstone", "links", got)
            if got == 0:
                break
    _log("stepstone", "unique_jobs", len(links))
    out, details = [], 0
    for jid, v in links.items():
        guess = v["slug"].replace("-", " ").lower()
        if RE_TITLE_HARD.search(guess) or not (RE_TITLE_INC.search(guess) or RE_TITLE_GEN.search(guess)
                                               or re.search(r"react|frontend|fullstack|full stack|typescript|javascript|web|app|software", guess)):
            _log("stepstone", "skipped_by_title")
            continue
        if details >= cfg.get("detail_limit", 100):
            break
        url = "https://www.stepstone.de/" + v["path"]
        code, page = _get_html("stepstone", url, pause)
        details += 1
        if code == 429:
            _log("stepstone", "details_rate_limited")
            break
        lds = _jsonld_jobs(page) if code == 200 else []
        if not lds:
            _log("stepstone", "no_jobposting_data")
            continue
        d = lds[0]
        org = d.get("hiringOrganization") or {}
        sal, salmax = _ld_salary(d)
        loc = _ld_location(d)
        remote = d.get("jobLocationType") == "TELECOMMUTE" or v["remote"]
        out.append(rec("stepstone", jid, org.get("name", "") if isinstance(org, dict) else str(org), html.unescape(d.get("title", "")),
                       url, loc + (" (Homeoffice)" if remote else ""), parse_date(d.get("datePosted")), remote or None,
                       sal, salmax, strip_html(d.get("description", ""))[:6000],
                       d.get("employmentType") if isinstance(d.get("employmentType"), str) else " ".join(d.get("employmentType") or []),
                       "", "stepstone"))
    _log("stepstone", "details_opened", details)
    if not links:
        raise RuntimeError(f"no jobs read: {SCRAPE_LOG.get('stepstone')}")
    return out


def instaffo():
    """Instaffo public job pages (jobs.instaffo.com, no login): category + city listing pages, then each job page
    (schema.org JobPosting when present, otherwise the page's title/heading). Added 26 Nov 2026."""
    cfg = CFG.get("instaffo", {})
    pause = cfg.get("pause", 1.0)
    slugs = {}
    for cat in cfg.get("categories", []):
        for city in cfg.get("cities", [""]):
            for page_no in range(1, cfg.get("pages", 4) + 1):
                url = f"https://jobs.instaffo.com/en/jobs/{cat}{city}" + (f"?page={page_no}" if page_no > 1 else "")
                code, page = _get_html("instaffo", url, pause)
                if code != 200:
                    _log("instaffo", f"list_{code}")
                    break
                before = len(slugs)
                for m in re.finditer(r'(?:https://jobs\.instaffo\.com)?/(?:en/|de/)?job/([a-z0-9][a-z0-9-]*-([0-9a-f]{10,}))', page):
                    slugs.setdefault(m.group(2), m.group(1))
                got = len(slugs) - before
                _log("instaffo", "links", got)
                if got == 0:
                    break
    _log("instaffo", "unique_jobs", len(slugs))
    out, details = [], 0
    for jid, slug in slugs.items():
        guess = slug.rsplit("-", 1)[0].replace("-", " ")
        if RE_TITLE_HARD.search(guess):
            _log("instaffo", "skipped_by_title")
            continue
        if details >= cfg.get("detail_limit", 80):
            break
        url = f"https://jobs.instaffo.com/en/job/{slug}"
        code, page = _get_html("instaffo", url, pause)
        details += 1
        if code != 200 or not page:
            _log("instaffo", f"detail_{code}")
            continue
        lds = _jsonld_jobs(page)
        if lds:
            d = lds[0]
            org = d.get("hiringOrganization") or {}
            sal, salmax = _ld_salary(d)
            loc = _ld_location(d)
            desc = strip_html(d.get("description", ""))[:6000]
            remote = d.get("jobLocationType") == "TELECOMMUTE" or bool(re.search(r"remote|home ?office|mobiles arbeiten", desc, re.I))
            out.append(rec("instaffo", jid, org.get("name", "") if isinstance(org, dict) else str(org),
                           html.unescape(d.get("title", "")), url, loc + (" (Remote)" if remote else ""),
                           parse_date(d.get("datePosted")), remote or None, sal, salmax, desc,
                           d.get("employmentType") if isinstance(d.get("employmentType"), str) else " ".join(d.get("employmentType") or []),
                           "", "instaffo"))
            continue
        # 27 Nov 2026: a closed Instaffo job still answers HTTP 200 and only the browser shows "Page not found".
        # Live Instaffo jobs always carry JobPosting data, so a page without it counts as gone.
        if cfg.get("require_jsonld", True):
            _log("instaffo", "gone_no_jobposting")
            continue
        h1 = re.search(r"<h1[^>]*>(.*?)</h1>", page, re.S)
        title = strip_html(h1.group(1)).strip() if h1 else ""
        if not title or GONE_TEXT.search(title):
            _log("instaffo", "no_title")
            continue
        text = strip_html(re.sub(r"(?is)<(script|style|noscript)[^>]*>.*?</\1>", " ", page))
        comp = re.search(r'"(?:companyName|company_name)"\s*:\s*"([^"]+)"', page)
        locm = re.search(r"(Düsseldorf|Köln|Cologne|Essen|Dortmund|Bochum|Duisburg|Berlin|Hamburg|München|Munich|Frankfurt|Stuttgart|Remote)[^<]{0,40}", text)
        remote = bool(re.search(r"\bremote\b|home ?office|mobiles arbeiten", text, re.I))
        out.append(rec("instaffo", jid, comp.group(1) if comp else "", title, url,
                       (locm.group(0) if locm else "Deutschland") + (" (Remote)" if remote else ""),
                       None, remote or None, "", None, text[:6000], "", "", "instaffo"))
    _log("instaffo", "details_opened", details)
    if not slugs:
        raise RuntimeError(f"no jobs read: {SCRAPE_LOG.get('instaffo')}")
    return out


BOARDS = {"adzuna": adzuna, "arbeitsagentur": arbeitsagentur, "arbeitnow": arbeitnow, "remotive": remotive,
          "jobicy": jobicy, "remoteok": remoteok, "himalayas": himalayas, "weworkremotely": weworkremotely,
          "hn": hn_hiring, "workingnomads": workingnomads, "germantechjobs": germantechjobs,
          "jooble": jooble, "careerjet": careerjet,
          "linkedin": linkedin, "xing": xing, "stepstone": stepstone, "instaffo": instaffo}


# ---------------------------------------------------------------- probing (auto-discovery of company feeds)
def slug_variants(name):
    name = re.sub(r"\b(gmbh|mbh|se|ag|kg|co\.?|ug|inc\.?|ltd\.?|llc|haftungsbeschränkt|& co\.? kg|ohg)\b", " ", name, flags=re.I)
    name = re.sub(r"\s+", " ", name).strip(" .,&-")
    n = name.lower().replace("&", "and").replace("ä", "ae").replace("ö", "oe").replace("ü", "ue").replace("ß", "ss")
    n = re.sub(r"[^a-z0-9 .\-]", "", n).strip()
    base = {re.sub(r"[ .]", "", n), re.sub(r"[ .]+", "-", n), re.sub(r"[ .\-]", "", n)}
    extra = set()
    for b in base:
        extra |= {b + "gmbh", b + "-gmbh", b + "hq", b + "-se", b + "ag"}
    return [s for s in list(base) + list(extra) if s]


def probe_one(name, industry):
    if time.time() > DEADLINES["probe"]:
        return None  # out of time for discovery this run; the name is tried again next run
    for slug in slug_variants(name)[:3]:
        tries = [
            ("ashby", {"slug": slug}),
            ("greenhouse", {"slug": slug}),
            ("greenhouse", {"slug": slug, "eu": True}),
            ("lever", {"slug": slug}),
            ("lever", {"slug": slug, "eu": True}),
            ("recruitee", {"slug": slug}),
            ("workable", {"slug": slug}),
            ("smartrecruiters", {"slug": slug}),
        ]
        for ats, extra in tries:
            c = dict(name=name, industry=industry, ats=ats, **extra)
            try:
                jobs = FETCHERS[ats](c)
            except Exception:
                continue
            if jobs and plausible(jobs):
                return c
    for slug in slug_variants(name)[:2]:
        if RATE_LIMITED.get("personio") or time.time() > DEADLINES["probe"]:
            break  # keep Personio's limit (and the time) for the real company boards
        c = dict(name=name, industry=industry, ats="personio", slug=slug, tld="de")
        try:
            jobs = personio(c)
            if jobs and plausible(jobs):
                return c
        except Exception:
            continue
    return None


def plausible(jobs):
    """Guard against slug collisions: the board must have at least one job in Germany/Europe/remote."""
    for j in jobs:
        l = (j.get("location") or "").lower()
        if RE_DE.search(l) or RE_NRW.search(l) or RE_OK_REGION.search(l) or j.get("remote"):
            return True
    return False


PROBE_LIMIT = int(os.environ.get("PROBE_LIMIT", "60"))

GENERIC_EMPLOYER = re.compile(r"jobgether|lemon\.io|toptal|turing|andela|crossover|hays|randstad|adecco|manpower|gulp|"
                              r"personal|recruit|consult|staffing|talent|headhunt|vermittlung|zeitarbeit|jobs? ?gmbh", re.I)


def run_probe(companies, harvested):
    """Find job feeds for new companies: names from candidates.txt + employers seen on job boards."""
    have = {c["name"].lower() for c in companies}
    misses = load("data/probe_misses.json", [])
    recent_miss = {m["name"].lower() for m in misses
                   if (NOW - (parse_date(m.get("date")) or NOW)).days < 30}
    todo = []
    for line in open(os.path.join(ROOT, "candidates.txt"), encoding="utf-8"):
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        name, _, ind = (p.strip() for p in line.partition("|"))
        if name.lower() not in have and name.lower() not in recent_miss:
            todo.append((name, ind))
            have.add(name.lower())
    for name, cnt in sorted(harvested.items(), key=lambda kv: -kv[1]):
        n = name.strip()
        if len(todo) >= PROBE_LIMIT:
            break
        if not n or len(n) > 60 or GENERIC_EMPLOYER.search(n) or n.lower() in have or n.lower() in recent_miss:
            continue
        todo.append((n, "from job boards"))
        have.add(n.lower())
    todo = todo[:PROBE_LIMIT]
    found = []
    misses = [m for m in misses if m["name"].lower() not in {t[0].lower() for t in todo}]
    with cf.ThreadPoolExecutor(16) as ex:
        for (name, ind), res in zip(todo, ex.map(lambda t: probe_one(*t), todo)):
            if res:
                res["addedBy"] = f"probe {TODAY}"
                found.append(res)
            else:
                misses.append({"name": name, "date": TODAY})
    save("data/probe_misses.json", misses[-5000:])
    STATUS["probe"] = {"tried": len(todo), "found": [f"{c['name']} ({c['ats']}:{c['slug']})" for c in found]}
    return found


RE_TECH_TITLE = re.compile(r"develop|entwickl|engineer|software|frontend|front-end|full[- ]?stack|react|typescript|"
                           r"javascript|mobile|web|app\b|programm|informatik", re.I)


def harvest_employers(raw):
    """Employers posting tech jobs in Germany/remote on the boards -> candidates for feed discovery.
    Ranked: React-type titles count 3, other tech titles 1."""
    counts = {}
    for r in raw:
        if r["source"] in FETCHERS:
            continue
        t = r["title"] or ""
        if not RE_TECH_TITLE.search(t):
            continue
        l = (r["location"] or "").lower()
        if not (RE_DE.search(l) or RE_NRW.search(l) or r.get("remote")):
            continue
        name = re.sub(r"\s+", " ", (r["company"] or "")).strip()
        if not name or RE_COMPANY_EXC.search(name.lower()):
            continue
        counts[name] = counts.get(name, 0) + (3 if title_ok(t, r["_desc"])[0] else 1)
    return counts


# ---------------------------------------------------------------- io
def load(rel, default):
    p = os.path.join(ROOT, rel)
    try:
        return json.load(open(p, encoding="utf-8"))
    except Exception:
        return default


def save(rel, obj):
    p = os.path.join(ROOT, rel)
    os.makedirs(os.path.dirname(p), exist_ok=True)
    with open(p, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=1)



# ---------------------------------------------------------------- link check (added 25 Nov 2026)
# Every saved job must open the job ad itself. Jobs from an employer's own feed (ashby, greenhouse, lever,
# personio, recruitee, workable, smartrecruiters) are live by definition: they came from the employer's API
# in this run. Everything from a job board is opened here (GitHub has open internet), redirects are
# followed to the employer's page, and ads that are gone are dropped before the hunt ever sees them.
FEED_SOURCES = {"ashby", "greenhouse", "lever", "personio", "recruitee", "workable", "smartrecruiters"}
BOARD_HOSTS = re.compile(r"(adzuna\.|jooble\.|careerjet\.|arbeitnow\.|himalayas\.|jobicy\.|remoteok\.|remotive\.|"
                         r"weworkremotely\.|workingnomads\.|indeed\.|google\.|jobgether\.|remoterocketship\.)", re.I)
GONE_TEXT = re.compile(
    r"(no longer (available|accepting|open|active)|job (has|is) (expired|closed)|position has been filled|"
    r"this (job|position|posting|vacancy) (is|has been) (closed|filled|removed)|job not found|page not found|"
    r"nicht mehr (verfügbar|verfuegbar|aktiv|online|besetzbar)|bereits besetzt|stelle ist (leider )?(nicht|geschlossen|besetzt)|"
    r"stellenanzeige (ist )?(leider )?(nicht mehr|abgelaufen)|anzeige ist abgelaufen|ausschreibung ist beendet|"
    r"we couldn.t find (this|the) job|diese stelle (gibt es|existiert) nicht)", re.I)


class _NoCookieRedirect(urllib.request.HTTPRedirectHandler):
    max_redirections = 8


def _open_final(url, timeout=20):
    """GET url following redirects. Returns (status, final_url, text[:200k])."""
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "text/html,application/xhtml+xml",
                                               "Accept-Language": "de-DE,de;q=0.9,en;q=0.8"})
    opener = urllib.request.build_opener(_NoCookieRedirect())
    ACTIVE[threading.current_thread().name] = (url, time.time())
    try:
        with opener.open(req, timeout=timeout) as r:
            body = _read_capped(r, wall=30, cap=400000)[:400000].decode("utf-8", "replace")
            return r.status, r.geturl(), body
    except urllib.error.HTTPError as e:
        return e.code, url, ""
    except Exception:
        return 0, url, ""
    finally:
        ACTIVE.pop(threading.current_thread().name, None)


def _job_id_in(url):
    m = re.findall(r"\d{5,}", url or "")
    return m[-1] if m else ""


_ATS_CACHE = {}
_ATS_LOCK = threading.Lock()


def _ats_feed(key, url):
    with _ATS_LOCK:
        if key in _ATS_CACHE:
            return _ATS_CACHE[key]
    try:
        code, body = http(url, timeout=20)
        val = (code, body.decode("utf-8", "replace") if isinstance(body, bytes) else str(body))
    except Exception:
        val = (0, "")
    with _ATS_LOCK:
        _ATS_CACHE[key] = val
    return val


def ats_listed(url):
    """29 Nov 2026: a closed Personio job page still loaded its title, so a page that opens proves nothing.
    Ask the ATS's public feed / API instead. True = listed, False = not listed (closed), None = can't tell."""
    u = url or ""
    m = re.search(r"https?://([a-z0-9-]+)\.jobs\.personio\.(?:de|com)/job/(\d+)", u)
    if m:
        code, body = _ats_feed("personio:" + m.group(1), f"https://{m.group(1)}.jobs.personio.de/xml?language=de")
        if code != 200 or "<position" not in body:
            return None
        return f"<id>{m.group(2)}</id>" in body
    m = re.search(r"https?://(?:job-boards|boards)(\.eu)?\.greenhouse\.io/([^/]+)/jobs/(\d+)", u)
    if m:
        api = "https://boards-api" + (m.group(1) or "") + f".greenhouse.io/v1/boards/{m.group(2)}/jobs/{m.group(3)}"
        code, _ = _ats_feed("gh:" + api, api)
        return True if code == 200 else False if code == 404 else None
    m = re.search(r"https?://jobs\.(eu\.)?lever\.co/([^/]+)/([0-9a-f-]{36})", u)
    if m:
        api = "https://api." + (m.group(1) or "") + f"lever.co/v0/postings/{m.group(2)}/{m.group(3)}"
        code, _ = _ats_feed("lever:" + api, api)
        return True if code == 200 else False if code == 404 else None
    m = re.search(r"https?://jobs\.ashbyhq\.com/([^/]+)/([0-9a-f-]{36})", u)
    if m:
        code, body = _ats_feed("ashby:" + m.group(1), f"https://api.ashbyhq.com/posting-api/job-board/{m.group(1)}")
        if code != 200 or '"jobs"' not in body:
            return None
        return m.group(2) in body
    m = re.search(r"https?://([a-z0-9-]+)\.recruitee\.com/o/([a-z0-9-]+)", u)
    if m:
        code, body = _ats_feed("recruitee:" + m.group(1), f"https://{m.group(1)}.recruitee.com/api/offers/")
        if code != 200 or '"offers"' not in body:
            return None
        return f'"slug":"{m.group(2)}"' in body.replace(" ", "")
    return None


def check_links(matches, budget_s=8 * 60):
    """Sets linkStatus on every match: "ok", "gone" or "unchecked" (site did not answer / blocked us).
    Board jobs whose ad redirects to the employer get url = the employer page (boardUrl keeps the old one)."""
    deadline = time.time() + budget_s
    host_sem = {h: threading.Semaphore(2) for h in ("linkedin", "xing", "stepstone")}
    stats = {"feed_ok": 0, "ok": 0, "gone": 0, "unchecked": 0, "moved_to_employer": 0}
    lock = threading.Lock()

    def one(m):
        if m["source"] in FEED_SOURCES:
            m["linkStatus"] = "ok"
            m["linkNote"] = "from the employer's own job feed in this run"
            with lock:
                stats["feed_ok"] += 1
            return
        if time.time() > deadline:
            m["linkStatus"] = "unchecked"
            with lock:
                stats["unchecked"] += 1
            return
        url = m["url"]
        sem = next((v for k, v in host_sem.items() if k in url), None)
        if sem:
            sem.acquire()
        try:
            code, final, body = _open_final(url)
            if sem:
                time.sleep(1.2)
        finally:
            if sem:
                sem.release()
        status, note = "unchecked", f"HTTP {code}"
        if code in (404, 410):
            status, note = "gone", f"HTTP {code}"
        elif code == 200 and "instaffo.com" in url and not _jsonld_jobs(body):
            status, note = "gone", "Instaffo page without job data (shows 'Page not found')"
        elif code == 200:
            plain = strip_html(re.sub(r"(?is)<(script|style|noscript)[^>]*>.*?</\1>", " ", body))[:60000]
            jid = _job_id_in(url)
            redirected_away = (m["source"] not in ("adzuna", "jooble", "careerjet", "hn", "arbeitsagentur")
                               and jid and jid not in final)
            if GONE_TEXT.search(plain[:20000]):
                status, note = "gone", "page says the ad is no longer available"
            elif redirected_away:
                status, note = "gone", "redirected to a list page"
            elif len(plain) < 300 and m["source"] not in ("linkedin",):
                status, note = "unchecked", "empty page"
            else:
                status, note = "ok", "opened " + NOW.strftime("%Y-%m-%d")
                listed = ats_listed(final or url)
                if listed is False:
                    status, note = "gone", "not listed in the employer's job feed any more (page still loads)"
                elif listed:
                    note = "listed in the employer's job feed " + NOW.strftime("%Y-%m-%d")
                if status == "ok" and final and final != url and not BOARD_HOSTS.search(final) and \
                        m["source"] in ("adzuna", "jooble", "careerjet", "arbeitnow", "himalayas", "jobicy",
                                        "remotive", "remoteok", "workingnomads", "weworkremotely"):
                    m["boardUrl"] = url
                    m["url"] = final.split("#")[0]
                    m.setdefault("employerUrl", m["url"])
                    with lock:
                        stats["moved_to_employer"] += 1
                elif BOARD_HOSTS.search(final) and m["source"] in ("adzuna", "jooble", "careerjet"):
                    note = "opens only the job board's page, no employer link"
                    m["linkBoardOnly"] = True
        m["linkStatus"], m["linkNote"] = status, note
        with lock:
            stats[status] += 1

    with cf.ThreadPoolExecutor(12) as ex:
        list(ex.map(one, matches))
    STATUS["links"] = stats
    kept = [m for m in matches if m.get("linkStatus") != "gone"]
    FUNNEL["link_gone"] = len(matches) - len(kept)
    return kept


def source_health(matches):
    """Per-source numbers for this run plus a short history, so a silent source is noticed at once."""
    hist = load("data/source_history.json", [])
    row = {"at": NOW.isoformat(timespec="seconds"), "fetched": {}, "matches": {}}
    for k, v in STATUS["sources"].items():
        row["fetched"][k] = v.get("fetched", v.get("checked", 0)) if isinstance(v, dict) and "error" not in v else 0
    for m in matches:
        row["matches"][m["source"]] = row["matches"].get(m["source"], 0) + 1
    hist = (hist + [row])[-15:]
    save("data/source_history.json", hist)
    health = {}
    for k, v in STATUS["sources"].items():
        if k in ("careerjet",):
            continue
        err = v.get("error") if isinstance(v, dict) else None
        zero_runs = 0
        for h in reversed(hist):
            if h["fetched"].get(k, 0) == 0:
                zero_runs += 1
            else:
                break
        health[k] = {"fetched": row["fetched"].get(k, 0), "matches": row["matches"].get(k, 0),
                     "state": "down" if (err or row["fetched"].get(k, 0) == 0) else "ok",
                     "error": (err or "")[:160], "zeroRunsInARow": zero_runs}
    STATUS["sourceHealth"] = health


def write_run_summary():
    """Plain-language run report: printed to the log and shown as a table on the GitHub run page."""
    sh = STATUS.get("sourceHealth", {}) if isinstance(STATUS.get("sourceHealth"), dict) else {}
    names = {"linkedin": "LinkedIn", "xing": "XING", "stepstone": "StepStone", "adzuna": "Adzuna",
             "arbeitsagentur": "Arbeitsagentur", "jooble": "Jooble", "germantechjobs": "GermanTechJobs",
             "arbeitnow": "Arbeitnow", "himalayas": "Himalayas", "weworkremotely": "We Work Remotely",
             "hn": "Hacker News", "remotive": "Remotive", "jobicy": "Jobicy", "remoteok": "RemoteOK",
             "workingnomads": "Working Nomads", "instaffo": "Instaffo", "companies": "Company career pages",
             "freelancermap": "freelancermap (freelance)", "linkedin_freelance": "LinkedIn contract (freelance)",
             "freelance_de": "freelance.de (freelance)", "hays": "Hays projects (freelance)", "gulp": "GULP (freelance)",
             "solcom": "SOLCOM (freelance)"}
    lines = ["## Job collector run — " + NOW.strftime("%d %b %Y %H:%M UTC"), "",
             f"**{STATUS.get('matches', 0)} jobs passed the filters, {STATUS.get('new', 0)} of them are new since the last run.** "
             f"Total time: {round(STATUS.get('timings', {}).get('_total', 0) / 60, 1)} min.", "",
             "| Source | Read | Kept | State | Why / note |", "|---|---:|---:|---|---|"]
    for k, v in STATUS.get("sources", {}).items():
        if k == "careerjet":
            continue
        h = sh.get(k, {})
        err = (v.get("error") if isinstance(v, dict) else "") or ""
        read = v.get("fetched", v.get("checked", 0)) if isinstance(v, dict) else 0
        kept = h.get("matches", STATUS.get("matchesBySource", {}).get(k, 0))
        if k in FREELANCE_BOARDS:
            kept = (STATUS.get("freelance") or {}).get("bySource", {}).get(k, 0)
        if k == "companies":
            kept = sum(n for src, n in STATUS.get("matchesBySource", {}).items() if src in FEED_SOURCES)
        note = err[:90]
        sc = (STATUS.get("scrape") or {}).get(k) or {}
        if sc.get("http_429") or sc.get("stopped_rate_limited"):
            note = (note + " " if note else "") + f"rate-limited by the site ({sc.get('http_429', 0)}× HTTP 429), read fewer jobs"
        if "budget used up" in err:
            note = "free call limit reached (day/week/30-day budget) — skipped this run, comes back as old calls age out (its jobs from the last 3 days are kept)"
        if k == "stepstone" and err:
            note = "StepStone does not answer GitHub — covered by the hunt instead"
        if h.get("zeroRunsInARow", 0) >= 2:
            note += f" · down {h['zeroRunsInARow']} runs in a row"
        state = "❌ down" if (err or not read) else ("⚠ partly" if "rate-limited" in note else "✅ ok")
        lines.append(f"| {names.get(k, k)} | {read} | {kept} | {state} | {note.strip()} |")
    lk = STATUS.get("links", {})
    if lk and "error" not in lk:
        lines += ["", f"**Links checked:** {lk.get('ok', 0)} opened live · {lk.get('gone', 0)} dead and removed · "
                      f"{lk.get('unchecked', 0)} site did not answer · {lk.get('feed_ok', 0)} straight from employer feeds · "
                      f"{lk.get('moved_to_employer', 0)} board links replaced by the employer's page"]
    fl = STATUS.get("freelance", {})
    if fl and "error" not in fl:
        lines += ["", f"**Freelance projects:** {fl.get('projects', 0)} passed the filters, {fl.get('new', 0)} new "
                      f"({', '.join(f'{k} {v}' for k, v in fl.get('bySource', {}).items())}) → out/freelance.json"]
    elif fl.get("error"):
        lines += ["", "**Freelance projects:** failed — " + fl["error"][:120]]
    co = STATUS.get("carriedOver", {})
    if co.get("jobs"):
        lines.append(f"**Kept from earlier runs** (source failed this time): {co['jobs']} jobs")
    f = STATUS.get("funnel", {})
    if f:
        lines += ["", "**Why jobs were dropped:** " + ", ".join(
            f"{ {'title': 'title not a fit', 'location': 'location', 'company': 'excluded company', 'duplicate': 'duplicate', 'too_old': 'too old', 'salary': 'salary below floor', 'employment': 'not permanent', 'link_gone': 'dead link'}.get(k, k)} {v}"
            for k, v in sorted(f.items(), key=lambda kv: -kv[1]) if k != "passed")]
    text = "\n".join(lines)
    print("\n" + text + "\n")
    path = os.environ.get("GITHUB_STEP_SUMMARY")
    if path:
        try:
            with open(path, "a", encoding="utf-8") as fh:
                fh.write(text + "\n")
        except Exception:
            pass
    try:
        os.makedirs(os.path.join(ROOT, "out"), exist_ok=True)
        with open(os.path.join(ROOT, "out", "summary.md"), "w", encoding="utf-8") as fh:
            fh.write(text + "\n")
    except Exception:
        pass

def norm_key(r):
    t = (r["title"] or "").lower()
    t = re.sub(r"\s*[|–-]\s*(germany|deutschland|remote|ireland|spain|sweden|uk|united kingdom|netherlands|france|poland|portugal|emea|europe|eu)\b.*$", "", t)
    t = re.sub(r"\((m|w|d|f|x|a|all genders?|gn|mwd|m/w/d|f/m/d|m/f/d|w/m/d|f/m/x|f/m/div)[^)]*\)", "", t)
    c = re.sub(r"\b(gmbh|se|ag|inc|ltd|llc|co|kg)\b", "", (r["company"] or "").lower())
    return re.sub(r"\W+", " ", f"{c}|{t}").strip()


# ---------------------------------------------------------------- freelance projects (added 27 Nov 2026)
# Freelance projects (remote or NRW, full-time and part-time). Projects are kept completely apart from the permanent jobs: they go to
# out/freelance.json and the hunt saves them to the Job Radar's "freelance" collection.
FLCFG = CFG.get("freelance", {})
FREELANCE_SOURCES = {"freelancermap", "linkedin_freelance"} | set(CFG.get("freelance", {}).get("sites", {}))
RE_FL_CORE = re.compile(r"react|frontend|front-end|front end|typescript|next\.?js|vue|nuxt|full[- ]?stack|javascript|"
                        r"node\.?js|web[- ]?(entwickl|develop|engineer)|expo|mobile app|app[- ]entwickl", re.I)
RE_FL_HARD = re.compile(r"\b(junior|praktik|werkstudent|working student|student|trainee|azubi|ausbildung|sap|abap|salesforce|"
                        r"servicenow|tester|test ?manager|testautomat|qa\b|scrum master|product owner|projektleit|project manager|"
                        r"wordpress|typo3|drupal|shopify|magento|php|\.net|c#|golang|embedded|devops|sre|admin|java(?!script)|kotlin|ios|android|flutter)", re.I)
RE_FL_GENERIC = re.compile(r"software|entwickler|developer|engineer|programmier", re.I)
RE_FL_STACK = re.compile(r"(?<![a-z])(react|typescript|next\.?js|react native|expo|vue|node\.?js)(?![a-z])", re.I)


def fl_title_ok(title, desc):
    t = (title or "").lower()
    if RE_FL_HARD.search(t) and not re.search(r"react|frontend|front-end|typescript|full[- ]?stack", t):
        return False
    if re.search(r"\bangular\b", t) and not re.search(r"react|vue|migration", t):
        return False
    if RE_FL_CORE.search(t):
        return True
    return bool(RE_FL_GENERIC.search(t) and desc and RE_FL_STACK.search(desc))


def _fl_pct(text):
    m = re.search(r"(\d{1,3})\s*%\s*(?:remote|home ?office)", text, re.I) or \
        re.search(r"(?:remote|home ?office)[^\d]{0,15}(\d{1,3})\s*%", text, re.I)
    if m:
        v = int(m.group(1))
        return v if 0 <= v <= 100 else None
    if re.search(r"(?:100\s*%|voll(?:ständig)?|full(?:y)?|komplett|rein)\s*remote|remote[- ]only|nur remote", text, re.I):
        return 100
    if re.search(r"\bvor[- ]ort\b|\bon[- ]?site\b|präsenz", text, re.I) and not re.search(r"remote", text, re.I):
        return 0
    return None


FL_LABELS = r"start(?:termin)?|projektstart|beginn|dauer|laufzeit|projektdauer|duration|auslastung|workload|kapazität|umfang|" \
            r"ort|einsatzort|location|remote|bewerbungsfrist|deadline|stundensatz|branche|sprache|projektsprache|vertragsart|eingetragen"


def _fl_field(text, labels, n=60):
    m = re.search(r"\b(?:%s)\s*:?\s*([^\n|]{2,%d})" % (labels, n), text, re.I)
    if not m:
        return ""
    v = re.split(r"\s(?:%s)\s*:" % FL_LABELS, m.group(1), flags=re.I)[0]
    return v.strip(" :-–,;")


def fl_facts(title, text):
    """Everything the hunt needs to judge a project, read from the project text."""
    t = text or ""
    rate = re.search(r"(\d{2,3})(?:[,.]\d{2})?\s*(?:€|eur|euro)\s*(?:/|pro|per|je)\s*(?:h|std|stunde|hour)", t, re.I) or \
        re.search(r"(?:stundensatz|rate|vergütung)[^\d\n]{0,25}(\d{2,3})(?:\s*[-–]\s*(\d{2,3}))?\s*(?:€|eur)", t, re.I)
    rate_max = None
    if rate:
        nums = [int(x) for x in rate.groups() if x and x.isdigit()]
        rate_max = max(nums) if nums else None
    work = _fl_field(t, r"auslastung|workload|kapazität|umfang", 40)
    full = bool(re.search(r"(100|9\d|8\d)\s*%", work) or re.search(r"vollzeit|full[- ]?time|5 tage|40\s*(h|std|stunden)", t, re.I))
    ger = bool(re.search(r"(sehr gute|fließende?|verhandlungssichere?|exzellente|ausgezeichnete)\s+deutsch|deutsch\s*(c1|c2|fließend|verhandlungssicher|muttersprach)|"
                         r"projektsprache\s*:?\s*deutsch|sprache\s*:?\s*deutsch|german\s*\(?(c1|c2|fluent|native)|fluent german", t, re.I))
    contract = "Festanstellung" if re.search(r"festanstellung|unbefristet|permanent", t, re.I) and not re.search(r"freiberuf|freelance", t, re.I) \
        else "ANÜ" if re.search(r"arbeitnehmerüberlassung|\banü\b", t, re.I) else "Freiberuflich"
    start = _fl_field(t, r"start(?:termin)?|projektstart|beginn", 30)
    dur = _fl_field(t, r"dauer|laufzeit|projektdauer|duration", 40)
    deadline = _fl_field(t, r"bewerbungsfrist|deadline", 20)
    stack = sorted(set(m.group(0).lower() for m in re.finditer(
        r"(?<![a-z])(react native|react|typescript|javascript|next\.?js|node\.?js|vue|angular|expo|aws|azure|gcp|python|java|kotlin|c#|\.net|"
        r"docker|kubernetes|graphql|postgres(?:ql)?|dynamodb|redis|lambda|cdk|terraform|cypress|jest|playwright|spark|databricks)(?![a-z])", t, re.I)))
    return {"remotePct": _fl_pct(title + " " + t[:4000]), "start": start, "duration": dur, "workload": work,
            "fullTime": full, "rate": rate.group(0) if rate else "", "rateMax": rate_max, "contractType": contract,
            "germanRequired": ger, "referencesRequired": bool(re.search(r"referenz", t, re.I)), "deadline": deadline,
            "stack": stack[:14]}


def freelancermap():
    """freelancermap.de public project pages (no login): skill category pages, then each project page."""
    cfg = FLCFG.get("freelancermap", {})
    pause = cfg.get("pause", 1.2)
    found = {}
    urls = [f"https://www.freelancermap.de/projekte/{c}" for c in cfg.get("categories", [])] + cfg.get("search_urls", [])
    for base in urls:
        for page_no in range(1, cfg.get("pages", 3) + 1):
            url = base if page_no == 1 else base + ("&" if "?" in base else "?") + f"pagenr={page_no}"
            code, page = _get_html("freelancermap", url, pause)
            if code != 200 or not page:
                _log("freelancermap", f"list_{code}")
                break
            before = len(found)
            links = list(re.finditer(r'href="((?:https://www\.freelancermap\.de)?/(?:projekt/[a-z0-9-]+|projektboerse/projekte/[^"]+?\.html))"', page))
            for i, m in enumerate(links):
                u = m.group(1)
                u = u if u.startswith("http") else "https://www.freelancermap.de" + u
                u = u.split("?")[0]
                if u in found:
                    continue
                chunk = strip_html(page[m.end(): links[i + 1].start() if i + 1 < len(links) else m.end() + 2500][:2500])
                found[u] = {"snippet": chunk[:600],
                            "date": (re.search(r"\b(\d{2}\.\d{2}\.\d{4})\b", chunk) or [None, ""])[1]}
            got = len(found) - before
            _log("freelancermap", "links", got)
            if got == 0:
                break
    _log("freelancermap", "unique_projects", len(found))
    out, opened = [], 0
    for u, v in found.items():
        guess = u.rsplit("/", 1)[-1].replace(".html", "").replace("-", " ")
        if not fl_title_ok(guess, v["snippet"]):
            _log("freelancermap", "skipped_by_title")
            continue
        if opened >= cfg.get("detail_limit", 70):
            break
        code, page = _get_html("freelancermap", u, pause)
        opened += 1
        if code != 200 or not page:
            _log("freelancermap", f"detail_{code}")
            continue
        body = re.sub(r"(?is)<(script|style|noscript|form)[^>]*>.*?</\1>", " ", page)
        text = strip_html(body)
        h1 = re.search(r"<h1[^>]*>(.*?)</h1>", page, re.S)
        title = strip_html(h1.group(1)).strip() if h1 else guess
        agency = re.search(r'href="[^"]*/projektanbieter/([^"]+?)-\d+\.html"', page)
        agency = urllib.parse.unquote_plus(agency.group(1)) if agency else ""
        lds = _jsonld_jobs(page)
        posted = parse_date(lds[0].get("datePosted")) if lds else None
        if not posted and v["date"]:
            try:
                posted = dt.datetime.strptime(v["date"], "%d.%m.%Y").replace(tzinfo=dt.timezone.utc)
            except Exception:
                posted = None
        if not agency and lds:
            org = lds[0].get("hiringOrganization") or {}
            agency = org.get("name", "") if isinstance(org, dict) else str(org)
        loc = _ld_location(lds[0]) if lds else ""
        if not loc:
            loc = (re.search(r"([A-ZÄÖÜ][a-zäöüß.\- ]{2,30}),?\s*(?:Deutschland|Germany)", text) or [None, ""])[1]
        gone = bool(GONE_TEXT.search(text[:20000]) or re.search(r"projekt (ist )?(bereits )?(beendet|abgelaufen|besetzt|nicht mehr verfügbar)", text[:20000], re.I))
        desc = text[:6000]
        r = rec("freelancermap", re.sub(r"\W+", "-", u.rsplit("/", 1)[-1])[:90], agency, title, u, loc, posted, None, "", None, desc,
                "", "", "freelancermap")
        r["_gone"] = gone
        r["_snippet"] = v["snippet"]
        out.append(r)
    _log("freelancermap", "details_opened", opened)
    if not found:
        raise RuntimeError(f"no projects read: {SCRAPE_LOG.get('freelancermap')}")
    return out


def linkedin_freelance():
    cfg = FLCFG.get("linkedin", {})
    time.sleep(cfg.get("start_delay_s", 180))  # let the main LinkedIn search finish first (fewer 429s)
    return linkedin(cfg.get("searches", []), "linkedin_freelance", {"f_JT": "C"}, cfg.get("detail_limit", 40))


def make_site(name):
    """Generic public project board / agency project list (27 Nov 2026): list pages from config, project links
    by regex, then each project page (schema.org JobPosting when present, else the page heading and text).
    No login anywhere. A site that renders its list only with JavaScript simply yields 0 and shows up as
    'down' in the run summary."""
    def run():
        cfg = FLCFG.get("sites", {}).get(name, {})
        pause = cfg.get("pause", 1.2)
        rx = re.compile(cfg["link_regex"])
        base = cfg.get("base", "")
        found = {}
        for tpl in cfg.get("list_urls", []):
            pages = range(1, cfg.get("pages", 3) + 1) if "{page}" in tpl else [1]
            for n in pages:
                code, page = _get_html(name, tpl.replace("{page}", str(n)), pause)
                if code != 200 or not page:
                    _log(name, f"list_{code}")
                    break
                before = len(found)
                for m in rx.finditer(page):
                    u = m.group(0)
                    u = html.unescape(u if u.startswith("http") else base + u).split("#")[0]
                    if cfg.get("strip_query", True):
                        u = u.split("?")[0]
                    found.setdefault(u, True)
                got = len(found) - before
                _log(name, "links", got)
                if got == 0:
                    break
        _log(name, "unique_projects", len(found))
        out, opened = [], 0
        for u in found:
            guess = re.sub(r"[-_/]+", " ", u.rsplit("/", 2)[-2] + " " + u.rsplit("/", 1)[-1])
            loose = cfg.get("prefilter") == "loose" and RE_FL_GENERIC.search(guess) and not RE_FL_HARD.search(guess)
            if cfg.get("prefilter_slug", True) and not loose and not fl_title_ok(guess, ""):
                _log(name, "skipped_by_title")
                continue
            if opened >= cfg.get("detail_limit", 40):
                break
            code, page = _get_html(name, u, pause)
            opened += 1
            if code != 200 or not page:
                _log(name, f"detail_{code}")
                continue
            text = strip_html(re.sub(r"(?is)<(script|style|noscript|form|nav|footer|header)[^>]*>.*?</\1>", " ", page))
            lds = _jsonld_jobs(page)
            d = lds[0] if lds else {}
            h1 = re.search(r"<h1[^>]*>(.*?)</h1>", page, re.S)
            title = html.unescape(d.get("title", "")) or (strip_html(h1.group(1)).strip() if h1 else "")
            if not title:
                _log(name, "no_title")
                continue
            org = d.get("hiringOrganization") or {}
            company = (org.get("name", "") if isinstance(org, dict) else str(org)) or cfg.get("company", "")
            loc = _ld_location(d) if d else ""
            if not loc:
                loc = _fl_field(text, r"einsatzort|ort|location|standort", 50)
            desc = (strip_html(d.get("description", "")) if d.get("description") else text)[:6000]
            gone = bool(GONE_TEXT.search(text[:20000]) or re.search(r"archiviertes projekt|projekt (ist )?(bereits )?(beendet|abgelaufen|besetzt)", text[:3000], re.I))
            r = rec(name, re.sub(r"\W+", "-", u.rsplit("/", 1)[-1] or u)[:90], company, title, u, loc,
                    parse_date(d.get("datePosted")) if d else None, None, "", None, desc,
                    d.get("employmentType") if isinstance(d.get("employmentType"), str) else "", "", name)
            r["_gone"] = gone
            r["_snippet"] = ""
            out.append(r)
        _log(name, "details_opened", opened)
        if not found:
            raise RuntimeError(f"no projects read: {SCRAPE_LOG.get(name)}")
        return out
    return run


FREELANCE_BOARDS = {"freelancermap": freelancermap, "linkedin_freelance": linkedin_freelance}
for _n in FLCFG.get("sites", {}):
    if not _n.startswith("_") and FLCFG["sites"][_n].get("enabled", True):
        FREELANCE_BOARDS[_n] = make_site(_n)


def fl_accept(r):
    """Freelance pre-filter (generous; the hunt makes the final call). Returns the project record or None."""
    desc = r.get("_desc", "")
    if r.pop("_gone", False):
        FL_FUNNEL["gone"] = FL_FUNNEL.get("gone", 0) + 1
        return None
    if not fl_title_ok(r["title"], desc):
        FL_FUNNEL["title"] = FL_FUNNEL.get("title", 0) + 1
        return None
    if re.search(r"\badesso\b", (r["company"] + " " + desc[:3000]).lower()):
        FL_FUNNEL["company"] = FL_FUNNEL.get("company", 0) + 1
        return None
    f = fl_facts(r["title"], desc + " " + r.pop("_snippet", ""))
    if r["source"].startswith("linkedin"):
        # 27 Nov 2026: LinkedIn's contract filter returned mostly permanent jobs in Germany. Keep a LinkedIn
        # job only when its own page was read and says it is freelance / contract / a project.
        emp = (r.get("employment") or r.get("employmentType") or "").lower()
        is_fl = re.search(r"contract|freelance|temporary|befristet|vertrag", emp) or \
            re.search(r"freelance|freiberuf|selbstständig|selbststaendig|contractor|\bcontract\b|projektbasis|"
                      r"projekteinsatz|stundensatz|hourly rate|day rate|tagessatz|b2b", desc[:6000], re.I)
        if not desc or not is_fl:
            FL_FUNNEL["not_freelance"] = FL_FUNNEL.get("not_freelance", 0) + 1
            return None
        if f["remotePct"] is None and r.get("remote"):
            f["remotePct"] = 100
        locl = (r["location"] or "").lower()
        if not (RE_DE.search(locl) or RE_NRW.search(r["location"] or "") or
                re.search(r"deutschland|germany|österreich|austria|schweiz|switzerland|europ|emea|\beu\b", locl)):
            FL_FUNNEL["location"] = FL_FUNNEL.get("location", 0) + 1   # 27 Nov: LinkedIn returned US contract jobs
            return None
    if f["contractType"] in ("Festanstellung", "ANÜ"):
        FL_FUNNEL["not_freelance"] = FL_FUNNEL.get("not_freelance", 0) + 1
        return None
    if f["rateMax"] and f["rateMax"] < FLCFG.get("rate_floor_eur", 75):
        FL_FUNNEL["rate"] = FL_FUNNEL.get("rate", 0) + 1
        return None
    loc = (r["location"] or "") + " " + desc[:1500]
    nrw = bool(RE_NRW.search(r["location"] or "") or RE_NRW.search(r["title"]))
    pct = f["remotePct"]
    if not nrw and pct is not None and pct < FLCFG.get("min_remote_pct_outside_nrw", 50):
        FL_FUNNEL["location"] = FL_FUNNEL.get("location", 0) + 1
        return None
    if RE_BAD_REGION.search((r["location"] or "").lower()) and not (RE_DE.search(loc.lower()) or RE_OK_REGION.search(loc.lower())):
        FL_FUNNEL["location"] = FL_FUNNEL.get("location", 0) + 1
        return None
    posted = parse_date(r["postedAt"])
    if posted and (NOW - posted).days > FLCFG.get("max_age_days", 30):
        FL_FUNNEL["too_old"] = FL_FUNNEL.get("too_old", 0) + 1
        return None
    r.update(f)
    r["nrw"] = nrw
    r["travel"] = "none" if (pct == 100) else ("NRW" if nrw else "travel to " + (r["location"] or "client site") + (f" ({100 - pct}% on-site)" if pct is not None else " (on-site share not stated)"))
    r["remoteProof"] = remote_proof(desc, r["location"])
    r["facts"] = key_facts(desc)
    r["description"] = desc[:4000]
    r["fingerprint"] = " ".join([f["start"][:12].lower()] + [x for x in f["stack"] if x not in ("javascript",)][:8])
    r["linkStatus"] = "ok" if desc else "unchecked"
    r["linkNote"] = ("project page opened " + TODAY) if desc else "project page not opened (rate limit)"
    r.pop("_desc", None)
    FL_FUNNEL["passed"] = FL_FUNNEL.get("passed", 0) + 1
    return r


FL_FUNNEL = {}
FL_STOP = [float("inf")]


def run_freelance():
    """Collect freelance projects into out/freelance.json (separate from the permanent jobs)."""
    if not FLCFG.get("enabled", True):
        return
    t0 = time.time()
    raw = []
    log(f"freelance search: {', '.join(FREELANCE_BOARDS)} (max 25 min)")

    def one(item):
        name, fn = item
        t1 = time.time()
        if t1 > FL_STOP[0]:
            return name, [], {"error": "freelance time budget used up"}, 0
        try:
            got = fn()
            return name, got, {"fetched": len(got)}, time.time() - t1
        except Exception as e:
            return name, [], {"error": str(e)[:160]}, time.time() - t1

    # runs at the same time as the job boards and stops with them (20-minute board budget)
    with cf.ThreadPoolExecutor(max_workers=len(FREELANCE_BOARDS)) as pool:
        for name, got, st, secs in pool.map(one, list(FREELANCE_BOARDS.items())):
            raw += got
            STATUS["sources"][name] = st
            STATUS["timings"][name] = round(secs)
            log(f"  freelance {name}: {st.get('fetched', 'ERROR ' + str(st.get('error', ''))[:100])} projects in {round(secs)}s")
    projects, keys = [], set()
    for r in raw:
        if not r.get("url") or not r.get("title"):
            continue
        a = fl_accept(r)
        if not a:
            continue
        k = norm_key(a)
        if k in keys:
            FL_FUNNEL["duplicate"] = FL_FUNNEL.get("duplicate", 0) + 1
            continue
        keys.add(k)
        projects.append(a)
    seen = load("data/freelance_seen.json", {})
    new = 0
    for pr in projects:
        first = seen.get(pr["id"]) or seen.get("k:" + norm_key(pr))
        if not first:
            first = NOW.isoformat(timespec="seconds")
            seen[pr["id"]] = first
            seen["k:" + norm_key(pr)] = first
            new += 1
        pr["firstSeen"] = first
    cutoff = (NOW - dt.timedelta(days=120)).isoformat()
    save("data/freelance_seen.json", {k: v for k, v in seen.items() if v >= cutoff})
    projects.sort(key=lambda m: m["firstSeen"], reverse=True)
    save("out/freelance.json", {"collectedAt": NOW.isoformat(timespec="seconds"), "count": len(projects), "new": new,
                                "funnel": FL_FUNNEL, "projects": projects})
    STATUS["freelance"] = {"projects": len(projects), "new": new, "funnel": FL_FUNNEL,
                           "bySource": {s: sum(1 for p in projects if p["source"] == s) for s in FREELANCE_BOARDS}}
    STATUS["timings"]["_freelance"] = round(time.time() - t0)
    log(f"freelance search done: {len(projects)} projects kept, {new} new")


# ---------------------------------------------------------------- main
def main():
    companies = load("data/companies.json", [])
    raw, fails = [], {}

    # 24 Nov 2026: the boards are independent websites, so read them all at the same time.
    # Before, they ran one after another and the run grew past GitHub's 45-minute limit.
    t_run = time.time()
    threading.Thread(target=_heartbeat, daemon=True).start()
    log("collector started")
    HARD_STOP[0] = t_run + 39 * 60   # GitHub stops the job at 45 minutes; leave time to filter and save
    STATUS["timings"] = {}

    def run_board(item):
        name, fn = item
        t0 = time.time()
        try:
            jobs = fn()
            return name, jobs, {"fetched": len(jobs)}, time.time() - t0
        except Exception as e:
            return name, [], {"error": str(e)[:160]}, time.time() - t0

    DEADLINES["boards"] = t_run + 20 * 60         # job boards get at most 20 minutes together

    def _fl():
        try:
            run_freelance()
        except Exception as e:
            STATUS["freelance"] = {"error": str(e)[:160]}
    fl_thread = None
    FL_STOP[0] = t_run + 25 * 60    # freelance sources stop reading 25 minutes after the start
    if "--no-freelance" not in sys.argv:   # freelance projects (27 Nov 2026) are read alongside the job boards
        fl_thread = threading.Thread(target=_fl, daemon=True)
        fl_thread.start()
    PHASE[0] = "job boards"
    log(f"job boards: {len(BOARDS)} sources started (max 20 min)")
    with cf.ThreadPoolExecutor(max_workers=len(BOARDS)) as pool:
        futs = {pool.submit(run_board, it): it[0] for it in BOARDS.items()}
        for f in cf.as_completed(futs):
            name, jobs, st, secs = f.result()
            raw += jobs
            STATUS["sources"][name] = st
            STATUS["timings"][name] = round(secs)
            log(f"  board {name}: {st.get('fetched', 'ERROR ' + str(st.get('error', ''))[:100])} jobs in {round(secs)}s")
    DEADLINES["boards"] = float("inf")
    STATUS["timings"]["_all_boards"] = round(time.time() - t_run)

    if "--no-probe" not in sys.argv:
        t0 = time.time()
        DEADLINES["probe"] = t0 + 6 * 60          # discovery gets at most 6 minutes
        PHASE[0] = "company discovery"
        log("company discovery started (max 6 min)")
        companies += run_probe(companies, harvest_employers(raw))
        STATUS["timings"]["_probe"] = round(time.time() - t0)
    t_companies = time.time()

    DEADLINES["companies"] = t_run + 38 * 60      # stop company pages at 38 minutes after the start
    def fetch_company(c):
        if time.time() > DEADLINES["companies"]:
            raise RuntimeError("time budget: not checked this run")
        return c, FETCHERS[c["ats"]](c)

    # One-time repair (19 Nov 2026): boards switched off without a stored reason were mostly
    # switched off by rate limits, not because they are gone. Give them a fresh start.
    for c in companies:
        if c.get("disabled") and not c.get("disabledReason"):
            c.pop("disabled", None)
            c.pop("failCount", None)

    active = [c for c in companies if not c.get("disabled")]
    PHASE[0] = "company career pages"
    log(f"company career pages: {len(active)} companies (stop at 38 min)")
    with cf.ThreadPoolExecutor(16) as ex:
        futs = {ex.submit(fetch_company, c): c for c in active}
        for f in cf.as_completed(futs):
            c = futs[f]
            try:
                _, jobs = f.result()
                raw += jobs
                c["lastOk"] = TODAY
                c.pop("failCount", None)
            except Exception as e:
                fails[c["name"]] = str(e)[:80]
                if "429" in str(e) or "time budget" in str(e):
                    continue  # rate limited / out of time: try again next run, never switch the company off for it
                c["failCount"] = c.get("failCount", 0) + 1
                if c["failCount"] >= 5:
                    c["disabled"] = True
                    c["disabledReason"] = str(e)[:80]
    STATUS["timings"]["_companies"] = round(time.time() - t_companies)
    log(f"company career pages done: {len(fails)} failed")
    STATUS["timings"]["_total"] = round(time.time() - t_run)
    STATUS["sources"]["companies"] = {"checked": len(active), "failed": len(fails),
                                      "rateLimited": sum(1 for v in fails.values() if "429" in v)}
    STATUS["errors"]["companies"] = fails

    if fl_thread:
        PHASE[0] = "waiting for freelance search"
        log("waiting for the freelance search to finish")
        fl_thread.join(timeout=max(5, t_run + 30 * 60 - time.time()))
        if fl_thread.is_alive():
            STATUS["freelance"] = {"error": "freelance search still running after 30 minutes — skipped this run"}

    PHASE[0] = "adzuna pages"
    log("reading Adzuna job pages")
    try:
        enrich_adzuna(raw, CFG["adzuna"].get("page_limit", 80))
    except Exception as e:
        STATUS["adzuna_pages"] = {"error": str(e)[:120]}

    # filter — company feeds first, so the employer's own posting wins over the LinkedIn/XING copy of a job
    raw.sort(key=lambda r: r["source"] in ("linkedin", "xing", "stepstone"))
    STATUS["scrape"] = SCRAPE_LOG
    matches, seen_keys = [], set()
    for r in raw:
        if not r.get("url") or not r.get("title"):
            continue
        a = accept(r)
        if not a:
            continue
        dedupe = norm_key(a)
        if dedupe in seen_keys:
            FUNNEL["duplicate"] = FUNNEL.get("duplicate", 0) + 1
            continue
        seen_keys.add(dedupe)
        a.pop("_desc", None)
        a.pop("_generic", None)
        matches.append(a)

    # CARRY-OVER (25 Nov 2026): a board that fails or is rate-limited in one run (Adzuna budget, LinkedIn 429,
    # StepStone blocking GitHub) used to vanish from latest.json until it worked again. Its jobs from the last
    # 3 days are kept instead (marked carriedOver) and their links are re-checked below like any other.
    try:
        prev = load("out/latest.json", {}).get("jobs", [])
        have = {norm_key(m) for m in matches}
        weak = {k for k, v in STATUS["sources"].items()
                if isinstance(v, dict) and ("error" in v or v.get("fetched", 1) == 0)}
        carried = 0
        cutoff3 = (NOW - dt.timedelta(days=3)).isoformat()
        for m in prev:
            if m.get("source") in weak and m.get("firstSeen", "") >= cutoff3 and norm_key(m) not in have:
                m["carriedOver"] = True
                matches.append(m)
                have.add(norm_key(m))
                carried += 1
        STATUS["carriedOver"] = {"sources": sorted(weak), "jobs": carried}
    except Exception as e:
        STATUS["carriedOver"] = {"error": str(e)[:120]}

    t_links = time.time()
    PHASE[0] = "link check"
    log(f"link check: {len(matches)} matches")
    try:
        matches = check_links(matches, budget_s=max(30, min(8 * 60, t_run + 42 * 60 - time.time())))
    except Exception as e:
        STATUS["links"] = {"error": str(e)[:160]}
    STATUS["timings"]["_links"] = round(time.time() - t_links)
    log("link check done")
    PHASE[0] = "saving"
    try:
        source_health(matches)
    except Exception as e:
        STATUS["sourceHealth"] = {"error": str(e)[:160]}

    seen = load("data/seen.json", {})
    new = []
    for m in matches:
        key = norm_key(m)
        first = seen.get(m["id"]) or seen.get("k:" + key)
        if not first:
            first = NOW.isoformat(timespec="seconds")
            seen[m["id"]] = first
            seen["k:" + key] = first
            new.append(m)
        m["firstSeen"] = first
    # prune memory older than 150 days
    cutoff = (NOW - dt.timedelta(days=150)).isoformat()
    seen = {k: v for k, v in seen.items() if v >= cutoff}

    matches.sort(key=lambda m: m["firstSeen"], reverse=True)
    save("out/latest.json", {"collectedAt": NOW.isoformat(timespec="seconds"), "count": len(matches), "jobs": matches})
    save("out/new.json", {"collectedAt": NOW.isoformat(timespec="seconds"), "count": len(new), "jobs": new})
    save("data/seen.json", seen)
    save("data/companies.json", companies)
    STATUS.update({"collectedAt": NOW.isoformat(timespec="seconds"), "rawJobs": len(raw), "matches": len(matches),
                   "new": len(new), "companies": len(companies), "activeCompanies": len(active)})
    STATUS["funnel"] = FUNNEL
    STATUS["matchesBySource"] = {}
    for m in matches:
        STATUS["matchesBySource"][m["source"]] = STATUS["matchesBySource"].get(m["source"], 0) + 1
    save("out/near_misses.json", NEAR_MISS)
    save("out/status.json", STATUS)
    try:
        write_run_summary()
    except Exception as e:
        print("summary failed:", e)
    log("finished — results saved")
    print(json.dumps({k: STATUS[k] for k in ("rawJobs", "matches", "new", "companies")}, indent=1))
    print(json.dumps(STATUS["sources"], indent=1))


if __name__ == "__main__":
    main()

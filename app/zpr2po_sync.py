"""
SAP PR -> PO live sync (scheduler) + the dashboard endpoint.

Source: SAP Production ICF service /sap/zpr2po (class ZCL_PR2PO_JSON_HANDLER, read-only),
one row per PR line + PO line with stage, pending with whom, days pending, deletion flags,
approvers L1-L8, GR / invoice and PR <-> PO links.

Every VG_ZPR2PO_INTERVAL_SECONDS (default 300 = 5 min) the recent months are reloaded; every
VG_ZPR2PO_FULL_EVERY cycles (default 12 = hourly) every month from VG_ZPR2PO_FROM is reloaded.
Each month window is REPLACED in SQL PR2PO.dbo.SAP_PR2PO (delete + insert in one transaction),
so a PR line that just got its PO, or a line deleted in SAP, never leaves a stale row behind.

Endpoints (CORS open, read-only, like /pr2po/data):
  GET /pr2po/live?from=YYYY-MM-DD&to=YYYY-MM-DD   rows (compact: fields + string table) +
                                                  QMS / NFA status per PR from VendorGlobe
  GET /pr2po/live/health                          last quick / full sync, rows, errors
  GET /pr2po/live/refresh[?full=1]                sync now (this server only)

Settings (pdrn.env in the API folder or machine env, VG_ prefix):
  VG_ZPR2PO_ENABLED            1 (default) / 0
  VG_ZPR2PO_URL                https://vhsmwps4ci.sap.smartworlddevelopers.com:20400/sap/zpr2po
  VG_ZPR2PO_USER / _PASSWORD   default: VG_PDRN_USER / VG_PDRN_PASSWORD
  VG_ZPR2PO_INTERVAL_SECONDS   300
  VG_ZPR2PO_QUICK_MONTHS       2   (current + previous month every cycle)
  VG_ZPR2PO_FULL_EVERY         12  (full re-scan every N cycles)
  VG_ZPR2PO_FROM               2024-04-01 (older open PRs / POs keep their approvers and release strategy)
  VG_ZPR2PO_TIMEOUT            900 seconds per SAP call
"""

import os
import sys
import threading
import time
from datetime import date, datetime, timedelta

import requests

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import db_config as cfg  # noqa: E402

try:
    from pdrn_sync import _load_env_file  # pdrn.env reader (re-read every cycle)
except Exception:  # noqa: BLE001
    def _load_env_file():
        return False

TABLE = "SAP_PR2PO"
DB = os.environ.get("VG_PR2PO_DB_NAME", "PR2PO")

FIELDS = [
    "STAGE_NO", "STAGE", "PENDING_WITH", "PENDING_SINCE", "DAYS_PENDING", "IS_DELETED", "PO_CANCELLED",
    "BANFN", "BNFPO", "PR_TYPE", "PR_DATE", "PR_CREATED_ON", "PR_CREATED_BY", "AFNAM", "WERKS", "PLANT_DESC",
    "EKGRP", "EKNAM", "KNTTP", "MATNR", "TXZ01", "PR_QTY", "MEINS", "PR_PRICE", "PR_VALUE", "BEDNR",
    "PR_LOEKZ", "EBAKZ", "BANPR", "PR_STATUS", "PR_FRGGR", "PR_FRGST", "PR_FRGZU", "PR_LEVELS",
    "PR_LEVELS_DONE", "PR_PENDING_WITH", "PR_REL_DATE", "PR_REJ_DATE", "PR_REJECTION",
    *[f"PR_APPR{i}" for i in range(1, 9)],
    "EBELN", "EBELP", "PO_TYPE", "PO_DATE", "PO_CREATED_BY", "LIFNR", "VENDOR", "PO_LOEKZ", "ELIKZ",
    "PO_QTY", "PO_PRICE", "PO_VALUE", "PO_TOTAL_VALUE", "WAERS", "PROCSTAT", "PO_STATUS", "PO_FRGGR",
    "PO_FRGSX", "PO_FRGZU", "PO_LEVELS", "PO_LEVELS_DONE", "PO_PENDING_WITH", "PO_REL_DATE",
    "PO_REJ_DATE", "PO_REJECTION", *[f"PO_APPR{i}" for i in range(1, 9)], "QMS_PR_NO", "ENFA_NO",
    "GR_QTY", "GR_VALUE", "GR_LAST_DATE", "IR_QTY", "IR_VALUE", "IR_LAST_DATE",
    "PRS_IN_PO", "PR_LIST_IN_PO", "POS_FOR_PR", "PO_LIST_FOR_PR",
]
NUMERIC = {"STAGE_NO", "DAYS_PENDING", "PR_QTY", "PR_PRICE", "PR_VALUE", "PR_LEVELS", "PR_LEVELS_DONE",
           "PO_QTY", "PO_PRICE", "PO_VALUE", "PO_TOTAL_VALUE", "PO_LEVELS", "PO_LEVELS_DONE",
           "GR_QTY", "GR_VALUE", "IR_QTY", "IR_VALUE", "PRS_IN_PO", "POS_FOR_PR"}

STATUS = {"enabled": None, "configured": False, "running": False, "last_run": None, "last_ok": None,
          "last_full_ok": None, "last_error": None, "last_error_at": None, "rows": None,
          "last_message": None, "cycle": 0}
_lock = threading.Lock()
_wake = threading.Event()


def _env(name, default=""):
    v = os.environ.get("VG_" + name)
    return default if v is None or v.strip() == "" else v.strip()


def _fy_start(d=None):
    d = d or date.today()
    return date(d.year if d.month >= 4 else d.year - 1, 4, 1)


def settings():
    _load_env_file()
    return {
        "enabled": _env("ZPR2PO_ENABLED", "1") == "1",
        "url": _env("ZPR2PO_URL", "https://vhsmwps4ci.sap.smartworlddevelopers.com:20400/sap/zpr2po"),
        "user": _env("ZPR2PO_USER", _env("PDRN_USER")),
        "password": _env("ZPR2PO_PASSWORD", _env("PDRN_PASSWORD")),
        "client": _env("ZPR2PO_CLIENT", _env("PDRN_CLIENT")),
        "verify": _env("ZPR2PO_VERIFY", "0") == "1",
        "interval": max(60, int(_env("ZPR2PO_INTERVAL_SECONDS", "300"))),
        "quick_months": max(1, int(_env("ZPR2PO_QUICK_MONTHS", "2"))),
        "full_every": max(1, int(_env("ZPR2PO_FULL_EVERY", "12"))),
        "from": _env("ZPR2PO_FROM", "2024-04-01"),
        "timeout": int(_env("ZPR2PO_TIMEOUT", "900")),
    }


# ---------------- SQL ----------------

def _conn(database=None, autocommit=True):
    import pyodbc
    c = pyodbc.connect(
        f"DRIVER={{{cfg.ODBC_DRIVER}}};SERVER={cfg.DB_SERVER};DATABASE={database or DB};"
        f"Trusted_Connection=yes;TrustServerCertificate=yes;", autocommit=autocommit, timeout=15)
    return c


def ensure_table():
    c = _conn("master")
    try:
        c.cursor().execute("IF DB_ID(?) IS NULL EXEC('CREATE DATABASE [' + ? + ']')", DB, DB)
    finally:
        c.close()
    c = _conn()
    try:
        cur = c.cursor()
        cols = ", ".join(f"[{f}] NVARCHAR(MAX) NULL" for f in FIELDS)
        cur.execute(
            f"IF OBJECT_ID('dbo.{TABLE}') IS NULL EXEC('CREATE TABLE dbo.{TABLE} ("
            f"[WIN] NVARCHAR(7) NOT NULL, [FETCHED_AT] DATETIME2 NOT NULL, {cols})')")
        cur.execute(f"SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_NAME = '{TABLE}'")
        have = {r[0].upper() for r in cur.fetchall()}
        for f in FIELDS:                       # new service columns are added, never dropped
            if f not in have:
                cur.execute(f"ALTER TABLE dbo.{TABLE} ADD [{f}] NVARCHAR(MAX) NULL")
        cur.execute(f"IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'IX_{TABLE}_WIN') "
                    f"CREATE INDEX IX_{TABLE}_WIN ON dbo.{TABLE} (WIN)")
    finally:
        c.close()


def _replace_window(win, rows, now):
    """Replace one month window's rows (one transaction: readers see old or new, never half)."""
    c = _conn(autocommit=False)
    try:
        cur = c.cursor()
        cur.execute(f"DELETE FROM dbo.{TABLE} WHERE WIN = ?", win)
        if rows:
            cur.fast_executemany = True
            cols = ["WIN", "FETCHED_AT"] + FIELDS
            sql = f"INSERT INTO dbo.{TABLE} ({', '.join(f'[{x}]' for x in cols)}) VALUES ({', '.join('?' * len(cols))})"
            data = [[win, now] + [None if r.get(f) is None else str(r.get(f)) for f in FIELDS] for r in rows]
            for i in range(0, len(data), 2000):
                cur.executemany(sql, data[i:i + 2000])
        c.commit()
    except Exception:
        c.rollback()
        raise
    finally:
        c.close()


# ---------------- SAP ----------------

def _month_windows(start_d, end_d):
    cur = date(start_d.year, start_d.month, 1)
    while cur <= end_d:
        nxt = date(cur.year + (cur.month == 12), cur.month % 12 + 1, 1)
        yield cur.strftime("%Y-%m"), max(cur, start_d), min(nxt - timedelta(days=1), end_d)
        cur = nxt


def fetch(s, d0, d1):
    params = {"saml2": "disabled", "from": d0.isoformat(), "to": d1.isoformat()}
    if s["client"]:
        params["sap-client"] = s["client"]
    if not s["verify"]:
        import urllib3
        urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
    r = requests.get(s["url"], params=params, auth=(s["user"], s["password"]), verify=s["verify"],
                     timeout=s["timeout"], headers={"Accept": "application/json"})
    if r.status_code == 401:
        raise RuntimeError("401 - SAP rejected the user/password")
    if r.status_code == 403:
        raise RuntimeError("403 - SAP user has no ME53N authorization (zpr2po checks S_TCODE ME53N)")
    if r.status_code == 404:
        raise RuntimeError("404 - /sap/zpr2po not active in SICF")
    if r.status_code != 200:
        raise RuntimeError(f"HTTP {r.status_code}: {r.text[:200]}")
    if r.text.lstrip()[:1] != "{":
        raise RuntimeError("SAP returned a web page instead of JSON (login page?)")
    ans = r.json()
    rows = ans.get("ROWS", ans.get("rows"))
    if not isinstance(rows, list):
        raise RuntimeError("answer has no ROWS")
    cnt = ans.get("COUNT", ans.get("count"))
    if cnt is not None and int(cnt) != len(rows):
        raise RuntimeError(f"COUNT {cnt} but {len(rows)} rows arrived")
    return [{str(k).upper(): v for k, v in x.items()} for x in rows]


def sync_once(full=False):
    s = settings()
    if not s["user"] or not s["password"]:
        raise RuntimeError("SAP user / password not set (VG_PDRN_USER / VG_PDRN_PASSWORD in pdrn.env)")
    today = date.today()
    if full:
        start = date.fromisoformat(s["from"])
    else:
        m = today.replace(day=1)
        for _ in range(s["quick_months"] - 1):
            m = (m - timedelta(days=1)).replace(day=1)
        start = m
    ensure_table()
    done, total, t0 = [], 0, time.time()
    for win, d0, d1 in _month_windows(start, today):
        t = time.time()
        rows = fetch(s, d0, d1)
        _replace_window(win, rows, datetime.now())
        done.append(f"{win}:{len(rows)} ({time.time() - t:.0f}s)")
        total += len(rows)
    return f"{'full' if full else 'quick'} · {total} rows · {', '.join(done)} · {time.time() - t0:.0f}s"


def _cycle(full):
    with _lock:
        STATUS.update(running=True, last_run=datetime.now().isoformat(timespec="seconds"))
        try:
            msg = sync_once(full=full)
            _bump()
            now = datetime.now().isoformat(timespec="seconds")
            STATUS.update(last_ok=now, last_message=msg, last_error=None)
            if full:
                STATUS["last_full_ok"] = now
            print(f"[zpr2po_sync] {now} {msg}", flush=True)
        except Exception as e:  # noqa: BLE001
            STATUS.update(last_error=str(e)[:500], last_error_at=datetime.now().isoformat(timespec="seconds"))
            print(f"[zpr2po_sync] ERROR: {e}", flush=True)
        finally:
            STATUS["running"] = False


def run_forever():
    cycle = 0
    while True:
        s = settings()
        STATUS["enabled"] = s["enabled"]
        STATUS["configured"] = bool(s["user"] and s["password"])
        if s["enabled"] and STATUS["configured"]:
            # a restart starts with a quick sync (the table keeps its data); the full reload
            # from ZPR2PO_FROM follows on its normal schedule - or now if the table is empty
            full = (cycle > 0 and cycle % s["full_every"] == 0) or not _has_rows()
            _cycle(full)
            cycle += 1
            STATUS["cycle"] = cycle
        _wake.wait(s["interval"])
        _wake.clear()


def start_background_thread():
    t = threading.Thread(target=run_forever, daemon=True, name="zpr2po_sync")
    t.start()
    return t


# ---------------- read side ----------------

# Everything below reads SAP_PR2PO once per sync (version bumps after each cycle) and keeps it
# in memory; concurrent requests wait for the one load in progress instead of each loading again.
_VER = [0]
_cache_lock = threading.RLock()   # re-entrant: the report build reads cached_rows() inside
_CACHE = {}


def _bump():
    _VER[0] += 1


def _has_rows():
    try:
        c = _conn()
        try:
            cur = c.cursor()
            cur.execute(f"IF OBJECT_ID('dbo.{TABLE}') IS NULL SELECT 0 ELSE SELECT COUNT(*) FROM (SELECT TOP 1 1 x FROM dbo.{TABLE}) t")
            return bool(cur.fetchone()[0])
        finally:
            c.close()
    except Exception:  # noqa: BLE001
        return False


def _cached(name, build):
    """build() once per sync version; one builder at a time, others wait and reuse."""
    v = _VER[0]
    hit = _CACHE.get(name)
    if hit and hit[0] == v:
        return hit[1]
    with _cache_lock:
        hit = _CACHE.get(name)
        if hit and hit[0] == v:
            return hit[1]
        val = build()
        _CACHE[name] = (v, val)
        return val


def cached_rows():
    return _cached("rows", load_rows)

def _num(v):
    try:
        x = float(str(v).replace(",", ""))
        return int(x) if x.is_integer() else x
    except (TypeError, ValueError):
        return 0


def _clean_date(v):
    s = str(v or "").strip()
    return "" if not s or s.startswith("0000") else s[:10]


def load_rows():
    """All current rows, one per (PR line, PO line). A PR line that has a PO row anywhere drops its
    older 'no PO yet' row (it lives in another month window until that window's next reload)."""
    import pyodbc  # noqa: F401
    c = _conn()
    try:
        cur = c.cursor()
        cur.execute("SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED")
        cur.execute(f"SELECT FETCHED_AT, {', '.join(f'[{f}]' for f in FIELDS)} FROM dbo.{TABLE} ORDER BY FETCHED_AT DESC")
        best = {}
        for rec in cur.fetchall():
            r = dict(zip(FIELDS, rec[1:]))
            k = (r["BANFN"] or "", r["BNFPO"] or "", r["EBELN"] or "", r["EBELP"] or "")
            if k not in best:                   # newest fetch wins
                best[k] = r
    finally:
        c.close()
    with_po = {(k[0], k[1]) for k in best if k[0] and k[2]}
    out = []
    for k, r in best.items():
        if k[0] and not k[2] and (k[0], k[1]) in with_po:
            continue
        for f in FIELDS:
            if f in NUMERIC:
                r[f] = _num(r[f])
            elif f.endswith("_DATE") or f in ("PENDING_SINCE", "PR_CREATED_ON"):
                r[f] = _clean_date(r[f])
            else:
                r[f] = (r[f] or "").strip()
        out.append(r)
    return out


# Report headings for /sappr2po (same names as scripts/pr2po_columns.py in the dashboard repo)
HEADINGS = [
    ('STAGE_NO', 'Stage No'),
    ('STAGE', 'Current Stage'),
    ('PENDING_WITH', 'Pending With'),
    ('PENDING_SINCE', 'Pending Since'),
    ('DAYS_PENDING', 'Days Pending'),
    ('IS_DELETED', 'Deleted'),
    ('PO_CANCELLED', 'PO Cancelled'),
    ('BANFN', 'PR Number'),
    ('BNFPO', 'PR Item'),
    ('PR_TYPE', 'PR Type'),
    ('PR_DATE', 'PR Date'),
    ('PR_CREATED_ON', 'PR Created On'),
    ('PR_CREATED_BY', 'PR Created By'),
    ('AFNAM', 'Requisitioner'),
    ('WERKS', 'Plant'),
    ('PLANT_DESC', 'Plant Name'),
    ('EKGRP', 'Purchasing Group'),
    ('EKNAM', 'Purchasing Group Name'),
    ('KNTTP', 'Account Assignment'),
    ('MATNR', 'Material'),
    ('TXZ01', 'Item Description'),
    ('PR_QTY', 'PR Quantity'),
    ('MEINS', 'Unit'),
    ('PR_PRICE', 'PR Price'),
    ('PR_VALUE', 'PR Value'),
    ('BEDNR', 'Tracking No'),
    ('PR_LOEKZ', 'PR Line Deleted'),
    ('EBAKZ', 'PR Closed'),
    ('BANPR', 'PR Status Code'),
    ('PR_STATUS', 'PR Status'),
    ('PR_FRGGR', 'PR Release Group'),
    ('PR_FRGST', 'PR Release Strategy'),
    ('PR_FRGZU', 'PR Release State'),
    ('PR_LEVELS', 'PR Approval Levels'),
    ('PR_LEVELS_DONE', 'PR Levels Approved'),
    ('PR_PENDING_WITH', 'PR Pending With'),
    ('PR_REL_DATE', 'PR Approved On'),
    ('PR_REJ_DATE', 'PR Rejected On'),
    ('PR_REJECTION', 'PR Rejection Reason'),
    ('PR_APPR1', 'PR Approver L1'),
    ('PR_APPR2', 'PR Approver L2'),
    ('PR_APPR3', 'PR Approver L3'),
    ('PR_APPR4', 'PR Approver L4'),
    ('PR_APPR5', 'PR Approver L5'),
    ('PR_APPR6', 'PR Approver L6'),
    ('PR_APPR7', 'PR Approver L7'),
    ('PR_APPR8', 'PR Approver L8'),
    ('EBELN', 'PO Number'),
    ('EBELP', 'PO Item'),
    ('PO_TYPE', 'PO Type'),
    ('PO_DATE', 'PO Date'),
    ('PO_CREATED_BY', 'PO Created By'),
    ('LIFNR', 'Vendor Code'),
    ('VENDOR', 'Vendor Name'),
    ('PO_LOEKZ', 'PO Line Deleted'),
    ('ELIKZ', 'Delivery Completed'),
    ('PO_QTY', 'PO Quantity'),
    ('PO_PRICE', 'PO Price'),
    ('PO_VALUE', 'PO Line Value'),
    ('PO_TOTAL_VALUE', 'PO Total Value'),
    ('WAERS', 'Currency'),
    ('PROCSTAT', 'PO Status Code'),
    ('PO_STATUS', 'PO Status'),
    ('PO_FRGGR', 'PO Release Group'),
    ('PO_FRGSX', 'PO Release Strategy'),
    ('PO_FRGZU', 'PO Release State'),
    ('PO_LEVELS', 'PO Approval Levels'),
    ('PO_LEVELS_DONE', 'PO Levels Approved'),
    ('PO_PENDING_WITH', 'PO Pending With'),
    ('PO_REL_DATE', 'PO Approved On'),
    ('PO_REJ_DATE', 'PO Rejected On'),
    ('PO_REJECTION', 'PO Rejection Reason'),
    ('PO_APPR1', 'PO Approver L1'),
    ('PO_APPR2', 'PO Approver L2'),
    ('PO_APPR3', 'PO Approver L3'),
    ('PO_APPR4', 'PO Approver L4'),
    ('PO_APPR5', 'PO Approver L5'),
    ('PO_APPR6', 'PO Approver L6'),
    ('PO_APPR7', 'PO Approver L7'),
    ('PO_APPR8', 'PO Approver L8'),
    ('QMS_PR_NO', 'QMS PR No'),
    ('ENFA_NO', 'e-NFA No'),
    ('GR_QTY', 'GR Quantity'),
    ('GR_VALUE', 'GR Value'),
    ('GR_LAST_DATE', 'Last GR Date'),
    ('IR_QTY', 'Invoice Quantity'),
    ('IR_VALUE', 'Invoice Value'),
    ('IR_LAST_DATE', 'Last Invoice Date'),
    ('PRS_IN_PO', 'PRs in this PO'),
    ('PR_LIST_IN_PO', 'PR Numbers in this PO'),
    ('POS_FOR_PR', 'POs for this PR'),
    ('PO_LIST_FOR_PR', 'PO Numbers for this PR'),
]


def report_rows():
    """SAP_PR2PO rows for the single 'SAP PR -> PO' report tab, keyed by friendly heading."""
    return [{h: r.get(f) for f, h in HEADINGS} for r in cached_rows()]


def report_payload():
    """The report as gzipped compact JSON {cols, data:[[...]]} - built once per sync.
    (58k rows x 92 columns as objects was ~100+ MB per request and every open report
    tab re-fetched it each minute, which jammed the API.)"""
    def build():
        import gzip
        import json
        cols = [h for _, h in HEADINGS]
        data = [[r.get(f) for f, _ in HEADINGS] for r in cached_rows()]
        body = json.dumps({"ok": True, "cols": cols, "data": data, "count": len(data),
                           "source": "zpr2po"}, default=str, separators=(",", ":")).encode()
        return gzip.compress(body, 5)
    return _cached("report_gz", build)


# ---------------- Open PR / Unreleased PR reports (same layout as the manual 30-11 Excel lists) ----

BANPR_TXT = {"01": "01 - NOT EDITED", "02": "02 - ACTIVE", "03": "03 - IN RELEASE",
             "04": "04 - RELEASE REFUSED", "05": "05 - RELEASE COMPLETED", "08": "08 - REJECTED"}
_OPENPR = {}
_openpr_lock = threading.Lock()


def _blank(x):
    return x in (None, "", "0", 0, False, "N", "No") or str(x).strip() in ("", "-", "0000-00-00")


def open_pr_reports():
    """{'unreleased': [...], 'open': [...]} - ONE ROW PER PR, built from the live SAP_PR2PO rows.
    A PR with any closed line (EBAKZ = X) is left out of both lists; deleted lines are ignored.
    Unreleased = PR with a line still in release (BANPR 03).
    Open       = otherwise, PR with a fully released line (BANPR 05) that has no live PO line yet
                 (ITEM OF REQUISITION lists those open items; PO NO shows POs on its other lines).
    QMS status / assignee come from VendorGlobe (by EPR = PR number, or 'SAP PR: ...' in Scope).
    Cached per sync for 2 minutes."""
    import time as _t
    v = _VER[0]
    hit = _OPENPR.get("x")
    if hit and hit[0] == v and _t.time() - hit[1] < 120:
        return hit[2]
    with _openpr_lock:
        hit = _OPENPR.get("x")
        if hit and hit[0] == v and _t.time() - hit[1] < 120:
            return hit[2]
        # one entry per PR, with its (non-deleted) lines
        prs = {}
        for r in cached_rows():
            if not _blank(r.get("PR_LOEKZ")):          # deleted PR line: ignore it
                continue
            banfn = str(r.get("BANFN") or "")
            if not banfn:
                continue
            item = str(r.get("BNFPO") or "").lstrip("0")
            p = prs.setdefault(banfn, {"lines": {}, "closed": False})
            if not _blank(r.get("EBAKZ")):             # any closed (X) line closes the PR for these lists
                p["closed"] = True
            ln = p["lines"].setdefault(item, {"r": r, "pos": set()})
            if r.get("EBELN") and _blank(r.get("PO_LOEKZ")):
                ln["pos"].add(str(r["EBELN"]))
        code = lambda r: str(r.get("BANPR") or "").strip().zfill(2) if r.get("BANPR") not in (None, "") else ""  # noqa: E731
        today = date.today()
        vg, _err = _vg_map(set(prs), (today - timedelta(days=900)).isoformat(), today.isoformat())
        unrel, opn = [], []
        for banfn in sorted(prs):
            p = prs[banfn]
            if p["closed"]:
                continue
            items = sorted(p["lines"].items(), key=lambda kv: int(kv[0] or 0))
            inrel = [(i, ln) for i, ln in items if code(ln["r"]) == "03"]
            openl = [(i, ln) for i, ln in items if code(ln["r"]) == "05" and not ln["pos"]]
            all_pos = sorted({e for _, ln in items for e in ln["pos"]})
            q = vg.get(banfn, {})

            def first(lst, f):
                return next((ln["r"].get(f) for _, ln in lst if ln["r"].get(f) not in (None, "")), None)

            def text(lst):
                t = first(lst, "TXZ01") or ""
                return f"{t} (+{len(lst) - 1} more)" if len(lst) > 1 else t

            def days(lst):
                ds = [ln["r"].get("DAYS_PENDING") for _, ln in lst if isinstance(ln["r"].get("DAYS_PENDING"), (int, float))]
                return max(ds) if ds else None
            if inrel:
                unrel.append({"EKGRP": first(inrel, "EKGRP"),
                              "PURCHASE REQUISITION": banfn, "LINE ITEMS": len(inrel),
                              "CREATED BY": first(inrel, "PR_CREATED_BY"), "SHORT TEXT": text(inrel),
                              "PLANT DESCRIPTION": first(inrel, "PLANT_DESC"), "PURCHASING DEPARTMENT": first(inrel, "EKNAM"),
                              "REQUISITIONER": first(inrel, "AFNAM"), "REQUISITION DATE": first(inrel, "PR_DATE"),
                              "PENDING WITH": first(inrel, "PR_PENDING_WITH"),
                              "PROCESSING STATE": BANPR_TXT["03"], "DAYS PENDING": days(inrel)})
            elif openl:
                opn.append({"EKGRP": first(openl, "EKGRP"),
                            "PURCHASE REQUISITION": banfn, "ITEM OF REQUISITION": ", ".join(i for i, _ in openl),
                            "LINE ITEMS": len(openl),
                            "REQUISITIONER": first(openl, "AFNAM"), "SHORT TEXT": text(openl),
                            "PLANT DESCRIPTION": first(openl, "PLANT_DESC"), "PURCHASING DEPARTMENT": first(openl, "EKNAM"),
                            "PO NO": ", ".join(all_pos) or None, "CLOSE STATUS": "Open",
                            "REQUISITION DATE": first(openl, "PR_DATE"), "TRACKING NUMBER": first(openl, "BEDNR"),
                            "PROCESSING STATE": BANPR_TXT["05"], "CREATED BY": first(openl, "PR_CREATED_BY"),
                            "QMS STATUS": q.get("PRH_Status_Desc"), "ASSIGN TO": q.get("assignee_name"),
                            "NFA STATUS": q.get("NFA_Status_Desc"), "DAYS PENDING": days(openl)})
        out = {"unreleased": unrel, "open": opn, "vg_error": _err}
        _OPENPR["x"] = (v, _t.time(), out)
        return out


def _vg_map(banfns, d0, d1):
    """QMS PR / NFA status per PR number from the VendorGlobe tables (best effort)."""
    try:
        import pr2po
        vg = pr2po._query_vg(d0, d1, set(banfns))
    except Exception as e:  # noqa: BLE001
        return {}, str(e)[:200]
    keep = ("PRH_Status_Desc", "PR_Pending_With", "PR_Pending_Since", "Project_Name", "PRH_Category_Name",
            "NFA_No", "ENFA_No", "NFA_Status_Desc", "NFA_Pending_With", "NFA_Pending_Since",
            "NFA_Created_Date", "ENFA_Date", "Vendor_Name", "Amount_Including_Tax", "assignee_name")
    out = {}
    for v in vg:
        epr = str(v.get("EPR_No") or "").strip()
        for key in (epr, v.get("SAP_PR_No")):   # own number, or 'SAP PR: 81...' in the Scope
            if key and key in banfns and key not in out:
                out[key] = {k: v.get(k) for k in keep if v.get(k) not in (None, "", "NA", "None")}
    return out, None


def register(app):
    from flask import jsonify, request

    @app.route("/pr2po/live")
    def pr2po_live():
        try:
            d0 = request.args.get("from") or settings()["from"]
            d1 = request.args.get("to") or date.today().isoformat()
            rows = load_rows()

            def in_range(r):
                d = r["PR_DATE"] or r["PO_DATE"]
                return bool(d) and d0 <= d <= d1

            open_all = request.args.get("open_all", "1") == "1"   # open items show whatever their date
            rows = [r for r in rows if in_range(r) or (open_all and 1 <= r["STAGE_NO"] <= 5)]
            # compact: every text value once in a string table
            strings, idx = [], {}

            def sid(v):
                i = idx.get(v)
                if i is None:
                    i = idx[v] = len(strings)
                    strings.append(v)
                return i

            packed = [[r[f] if f in NUMERIC else sid(r[f]) for f in FIELDS] for r in rows]
            banfns = {r["BANFN"] for r in rows if r["BANFN"]}
            vg, vg_err = _vg_map(banfns, d0, d1)
            return jsonify({"ok": True, "from": d0, "to": d1, "count": len(rows),
                            "asOn": STATUS["last_ok"], "lastFull": STATUS["last_full_ok"],
                            "syncError": STATUS["last_error"], "vgError": vg_err,
                            "fields": FIELDS, "numeric": sorted(NUMERIC), "s": strings, "rows": packed,
                            "vg": vg})
        except Exception as e:  # noqa: BLE001
            return jsonify({"ok": False, "error": str(e)}), 200

    @app.route("/pr2po/openpr")
    def pr2po_openpr():
        """Open PR + Unreleased PR report rows for the dashboard's Reports section."""
        try:
            d = open_pr_reports()
            return jsonify({"ok": True, "as_on": STATUS.get("last_ok"), **d})
        except Exception as e:  # noqa: BLE001
            return jsonify({"ok": False, "error": str(e)[:300]}), 200

    @app.route("/pr2po/live/health")
    def pr2po_live_health():
        s = settings()
        info = {k: v for k, v in STATUS.items()}
        info.update(source=s["url"], table=f"{DB}.dbo.{TABLE}", every_seconds=s["interval"],
                    quick_months=s["quick_months"], full_every=s["full_every"], full_from=s["from"])
        try:
            c = _conn()
            cur = c.cursor()
            cur.execute(f"SELECT WIN, COUNT(*), MAX(FETCHED_AT) FROM dbo.{TABLE} GROUP BY WIN ORDER BY WIN")
            info["windows"] = {w: {"rows": n, "fetched": str(t)[:19]} for w, n, t in cur.fetchall()}
            c.close()
        except Exception as e:  # noqa: BLE001
            info["windows"] = f"error: {e}"
        return jsonify(info)

    @app.route("/pr2po/live/refresh")
    def pr2po_live_refresh():
        if request.remote_addr not in ("127.0.0.1", "::1"):
            return jsonify({"ok": False, "message": "only from the API server itself"}), 403
        if STATUS["running"]:
            return jsonify({"ok": False, "message": "a sync is already running - see /pr2po/live/health"})
        full = request.args.get("full") == "1"
        threading.Thread(target=_cycle, args=(full,), daemon=True).start()
        return jsonify({"ok": True, "message": f"{'full' if full else 'quick'} sync started - see /pr2po/live/health"})


if __name__ == "__main__":
    print(sync_once(full="--full" in sys.argv))


# ---------------- feed for the existing PR -> PO journey page (/pr2po/data) ----------------

def _rel_all(r, p):
    return [r[f"{p}_APPR{i}"] for i in range(1, 9) if r[f"{p}_APPR{i}"]]


def legacy(startdate, enddate, extra_prs, extra_pos=frozenset()):
    """The SAP legs of /pr2po/data from SAP_PR2PO, in the field names the PR -> PO page already
    reads (SAP_PR line columns + SAP_PO header columns), plus the new live fields: real release
    dates, who the SAP release is pending with, approvers L1-L8, GR / invoice, PRs in a PO.
    Returns (pr_lines, po_headers{EBELN: header}); ([], {}) when the table is empty / missing."""
    try:
        rows = cached_rows()
    except Exception:  # noqa: BLE001
        return [], {}
    if not rows:
        return [], {}
    lo, hi = startdate, enddate
    inwin = lambda d: bool(d) and lo <= d[:10] <= hi  # noqa: E731

    # PO headers
    pos = {}
    for r in rows:
        if not r["EBELN"]:
            continue
        h = pos.get(r["EBELN"])
        if h is None:
            h = pos[r["EBELN"]] = {
                "EBELN": r["EBELN"], "BADAT": r["PO_DATE"], "AEDAT": r["PO_REL_DATE"] or None,
                "FRGZU": r["PO_FRGZU"], "FRGKE": "G" if r["PO_STATUS"] == "Released" else "",
                "FRGGR": r["PO_FRGGR"], "FRGSX": r["PO_FRGSX"],
                "PROCSTAT": r["PROCSTAT"], "LOEKZ": "X" if r["PO_CANCELLED"] == "X" else "",
                "NAME1": r["VENDOR"], "LIFNR": r["LIFNR"], "BSART": r["PO_TYPE"], "EKGRP": r["EKGRP"],
                "EKNAM": r["EKNAM"], "PLANT_DESC": r["PLANT_DESC"], "TXZ01": r["TXZ01"],
                "NETWR": f"{float(r['PO_TOTAL_VALUE'] or 0):.2f}", "NETWR_INV": 0.0, "GR_VALUE": 0.0,
                "BANFN": None, "BANFNS": [], "ITEMS_SEEN": 0, "ITEMS_GONE": 0, "SRC": "zpr2po",
                "CANCELLED": "1" if r["PO_CANCELLED"] == "X" else "0",
                "PO_STATUS": r["PO_STATUS"], "PO_PENDING_WITH": r["PO_PENDING_WITH"],
                "PO_LEVELS": r["PO_LEVELS"], "PO_LEVELS_DONE": r["PO_LEVELS_DONE"],
                "PO_REL_DATE": r["PO_REL_DATE"], "PO_REJ_DATE": r["PO_REJ_DATE"],
                "PO_REJECTION": r["PO_REJECTION"], "PO_APPR": _rel_all(r, "PO"),
                "PO_CREATED_BY": r["PO_CREATED_BY"], "QMS_PR_NO": r["QMS_PR_NO"], "ENFA_NO": r["ENFA_NO"],
                "GR_LAST_DATE": r["GR_LAST_DATE"], "IR_LAST_DATE": r["IR_LAST_DATE"],
                "STAGE_NO": 100, "STAGE": "", "PENDING_WITH": "", "PENDING_SINCE": "", "DAYS_PENDING": 0,
                "_lines": set(),
            }
        if (r["EBELN"], r["EBELP"]) not in h["_lines"]:
            h["_lines"].add((r["EBELN"], r["EBELP"]))
            h["ITEMS_SEEN"] += 1
            h["ITEMS_GONE"] += 1 if r["PO_LOEKZ"] else 0
            h["NETWR_INV"] += float(r["IR_VALUE"] or 0)
            h["GR_VALUE"] += float(r["GR_VALUE"] or 0)
        if r["BANFN"] and r["BANFN"] not in h["BANFNS"]:
            h["BANFNS"].append(r["BANFN"])
        s = r["STAGE_NO"] if 1 <= r["STAGE_NO"] <= 5 else 100 + r["STAGE_NO"]
        if s < h["STAGE_NO"] or (s == h["STAGE_NO"] and r["DAYS_PENDING"] > h["DAYS_PENDING"]):
            h.update(STAGE_NO=s, STAGE=r["STAGE"], PENDING_WITH=r["PENDING_WITH"],
                     PENDING_SINCE=r["PENDING_SINCE"], DAYS_PENDING=r["DAYS_PENDING"])
    for h in pos.values():
        h.pop("_lines")
        h["BANFN"] = h["BANFNS"][0] if h["BANFNS"] else None
        if h["STAGE_NO"] >= 100:
            h["STAGE_NO"] -= 100
        for k in ("ITEMS_SEEN", "ITEMS_GONE"):
            h[k] = str(h[k])
        for k in ("NETWR_INV", "GR_VALUE"):
            h[k] = f"{h[k]:.2f}"

    # PR lines (one per PR item; its POs come through the headers' BANFNS)
    po_in_win = {e for e, h in pos.items() if inwin(h["BADAT"]) or inwin(h["AEDAT"] or "") or e in extra_pos}
    prl = {}
    for r in rows:
        if not r["BANFN"]:
            continue
        k = (r["BANFN"], r["BNFPO"])
        cur = prl.get(k)
        if cur is None:
            cur = prl[k] = {
                "Banfn": r["BANFN"], "Bnfpo": r["BNFPO"], "Erdat": r["PR_CREATED_ON"], "Badat": r["PR_DATE"],
                "Frgdt": r["PR_REL_DATE"], "RelStatus": r["PR_STATUS"],
                "Frgkz": "R" if r["PR_STATUS"] == "Released" else ("X" if r["PR_STATUS"] == "Rejected" else ""),
                "Statu": "", "Loekz": r["PR_LOEKZ"], "Ebeln": "", "Bedat": "", "Ernam": r["PR_CREATED_BY"],
                "Afnam": r["AFNAM"], "Ekgrp": r["EKGRP"], "Eknam": r["EKNAM"], "Ekorg": "", "Werks": r["WERKS"],
                "PlantDesc": r["PLANT_DESC"], "Bsart": r["PR_TYPE"], "Txz01": r["TXZ01"],
                "Netwr": f"{float(r['PR_VALUE'] or 0):.2f}", "SRC": "zpr2po", "Procstat": r["BANPR"],
                "Knttp": r["KNTTP"], "GONE": "0", "Ebakz": r["EBAKZ"],
                "PrPendingWith": r["PR_PENDING_WITH"], "PrLevels": r["PR_LEVELS"], "PrDone": r["PR_LEVELS_DONE"],
                "PrFrggr": r["PR_FRGGR"], "PrFrgst": r["PR_FRGST"],
                "PrRelDate": r["PR_REL_DATE"], "PrRejDate": r["PR_REJ_DATE"], "PrRejection": r["PR_REJECTION"],
                "PrAppr": _rel_all(r, "PR"), "Ebelns": [], "_in": False,
            }
        if r["EBELN"] and r["EBELN"] not in cur["Ebelns"]:
            cur["Ebelns"].append(r["EBELN"])
            if not cur["Ebeln"] or (not r["PO_LOEKZ"] and cur.get("_del")):
                cur["Ebeln"], cur["Bedat"], cur["_del"] = r["EBELN"], r["PO_DATE"], bool(r["PO_LOEKZ"])
        if inwin(r["PR_DATE"]) or r["BANFN"] in extra_prs or r["EBELN"] in po_in_win:
            cur["_in"] = True
    lines = []
    for v in prl.values():
        if v.pop("_in"):
            v.pop("_del", None)
            lines.append(v)
    return lines, pos

"""
PR -> PO journey endpoints for the DASHBOARD_SWD "PR to PO" page.

Everything is served from LOCAL databases on this server — no request
ever waits on the SAP BI server or the vendor:

  sap_pr : PR2PO.dbo.SAP_PR   (mirror of SWDBIDB.dbo.PRD_PR,
           synced every 5 min by sap_sync.py)
  sap_po : PR2PO.dbo.SAP_PO   (mirror of SWDBIDB.dbo.PRD_PurchaseOrder),
           aggregated to PO-header level
  vg     : VendorGlobe_PR.dbo.PRNFATatReportHistory (existing 5-min
           VendorGlobe sync — QMS PR + NFA approval levels)

The dashboard stitches the legs client-side by PR number
(SAP_PR.Banfn == VendorGlobe EPR_No) and PO number
(SAP_PR.Ebeln == SAP_PO.EBELN).

Endpoints:
  GET /pr2po/data?startdate=YYYY-MM-DD&enddate=YYYY-MM-DD
  GET /pr2po/health   (local DBs + source .33 + sync freshness)
"""

import os
import re
from datetime import date, timedelta

from flask import jsonify, request

import db_config as cfg
import sap_sync


def _env(name, default):
    return os.environ.get("VG_" + name, default)


PR2PO_DB_NAME = _env("PR2PO_DB_NAME", "PR2PO")

# Slim column sets -- keep the payload lean; the page computes the rest.
SAP_PR_COLS = [
    "Banfn", "Bnfpo", "Erdat", "Badat", "Frgdt", "RelStatus", "Frgkz",
    "Statu", "Loekz", "Ebeln", "Bedat", "Ernam", "Afnam", "Ekgrp",
    "Eknam", "Ekorg", "Werks", "PlantDesc", "Bsart", "Txz01", "Netwr",
]
VG_COLS = [
    "EPR_No", "Is_Sap_Pr", "Project_Name", "PRH_Category_Name",
    "PRH_Sub_Category_Name", "Scope", "PR_Budget",
    "PR_Created_Date", "PRN_Date", "Replication_Date", "PRH_Status", "PRH_Status_Desc",
    "PR_Pending_With", "PR_Pending_Since",
    "Validator_One", "Validator_One_Date", "Validator_Two", "Validator_Two_Date",
    "CP_Team", "CP_Team_Date", "PR_Assigners", "Assignee_Team_Date",
    "assignee_name", "cp_name", "recomender_name", "final_approver_name",
    "Account_Assignment_Id",
    "CP_Team_Msg", "Assignee_Team_Msg",
    "NFA_No", "ENFA_No", "NFA_Created_Date", "Submitted_Date", "ENFA_Date",
    "nfa_status", "NFA_Status_Desc", "NFA_Pending_With", "NFA_Pending_Since",
    "Level_One_Team", "Level_One_Date", "Level_Two_Team", "Level_Two_Date",
    "Level_Three_Team", "Level_Three_Date", "Level_Four_Team", "Level_Four_Date",
    "Level_Five_Team", "Level_Five_Date", "Level_Six_Team", "Level_Six_Date",
    "Level_Seven_Team", "Level_Seven_Date", "Level_Eight_Team", "Level_Eight_Date",
    "Vendor_Name", "Amount_Including_Tax", "Amount_Excluding_Tax",
    "PR_To_NFA_TAT",
]


def _connect(database):
    import pyodbc
    conn = pyodbc.connect(
        f"DRIVER={{{cfg.ODBC_DRIVER}}};SERVER={cfg.DB_SERVER};"
        f"DATABASE={database};Trusted_Connection=yes;TrustServerCertificate=yes;",
        timeout=8,
    )
    # Dashboard reads must never block on (or deadlock with) the sync
    # writers' upsert transactions - dirty reads are fine for reporting.
    try:
        conn.cursor().execute("SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED")
    except Exception:  # noqa: BLE001
        pass
    return conn


def _dict_rows(cur):
    got = [d[0] for d in cur.description]
    return [
        {c: (str(v).strip() if v is not None else None) for c, v in zip(got, r)}
        for r in cur.fetchall()
    ]


def _query_sap_local(startdate, enddate, extra_prs):
    """SAP PR lines created in the window OR whose PR number appears in
    the VendorGlobe window (two-way match: a QMS PR replicated from a
    SAP PR created before the window still needs its SAP leg + PO link).
    Then PO headers for every follow-on PO of that PR set."""
    conn = _connect(PR2PO_DB_NAME)
    try:
        cur = conn.cursor()
        extra = sorted({p for p in extra_prs if p})
        col_list = ", ".join(f"[{c}]" for c in SAP_PR_COLS)

        cur.execute("IF OBJECT_ID('tempdb..#prs') IS NOT NULL DROP TABLE #prs; "
                    "CREATE TABLE #prs (p varchar(20) PRIMARY KEY);")
        for i in range(0, len(extra), 500):
            chunk = extra[i:i + 500]
            cur.execute("INSERT INTO #prs (p) VALUES " + ",".join(["(?)"] * len(chunk)), chunk)

        # NOTE: in this extract Erdat is the refresh date; Badat is the
        # true requisition/creation date - window on Badat. A PR also
        # belongs to the window when its follow-on PO was created or
        # changed (approved) inside it - an old PR whose PO got released
        # this month is current activity, not history.
        cur.execute(
            f"SELECT {col_list} FROM [dbo].[SAP_PR] "
            f"WHERE ([Badat] >= ? AND [Badat] <= ?) "
            f"   OR [Banfn] IN (SELECT p FROM #prs) "
            f"   OR ([Ebeln] IS NOT NULL AND [Ebeln] <> '' AND [Ebeln] IN ("
            f"        SELECT [EBELN] FROM [dbo].[SAP_PO] "
            f"        WHERE ([BADAT] >= ? AND [BADAT] <= ?) "
            f"           OR ([AEDAT] >= ? AND [AEDAT] <= ?))) "
            f"ORDER BY [Badat] DESC",
            startdate, enddate, startdate, enddate, startdate, enddate,
        )
        sap_pr = _dict_rows(cur)

        # PO headers for the POs those PR lines created (line -> header agg).
        cur.execute(
            "SELECT [EBELN], MIN([BADAT]) AS [BADAT], MAX([AEDAT]) AS [AEDAT], "
            "  MAX([FRGZU]) AS [FRGZU], MAX([FRGKE]) AS [FRGKE], "
            "  MAX([PROCSTAT]) AS [PROCSTAT], MAX([LOEKZ]) AS [LOEKZ], "
            "  MAX([NAME1]) AS [NAME1], MAX([BSART]) AS [BSART], "
            "  MAX([EKGRP]) AS [EKGRP], MAX([EKNAM]) AS [EKNAM], "
            "  MAX([PLANT_DESC]) AS [PLANT_DESC], MAX([TXZ01]) AS [TXZ01], "
            "  SUM([NETWR]) AS [NETWR], SUM([NETWR_INV]) AS [NETWR_INV] "
            "FROM [dbo].[SAP_PO] "
            "WHERE [EBELN] IN (SELECT DISTINCT [Ebeln] FROM [dbo].[SAP_PR] "
            "  WHERE (([Badat] >= ? AND [Badat] <= ?) OR [Banfn] IN (SELECT p FROM #prs)) "
            "  AND [Ebeln] IS NOT NULL AND [Ebeln] <> '') "
            "   OR ([BADAT] >= ? AND [BADAT] <= ?) "
            "   OR ([AEDAT] >= ? AND [AEDAT] <= ?) "
            "GROUP BY [EBELN]",
            startdate, enddate, startdate, enddate, startdate, enddate,
        )
        sap_po = _dict_rows(cur)
        return sap_pr, sap_po
    finally:
        conn.close()


def _load_odata_pr(startdate, enddate, extra_prs):
    """PR lines from the live SAP OData table (ODATA_PR, filled by
    odata_sync once VG_ODATA_ENTITIES includes PR_DATASet). Same
    window-or-PR-set semantics as the mirror query; values stored as
    strings ('2026-09-18 00:00:00'), which compare correctly against
    ISO date strings. Returns [] until the table exists."""
    try:
        conn = _connect(PR2PO_DB_NAME)
    except Exception:  # noqa: BLE001
        return []
    try:
        cur = conn.cursor()
        try:
            cur.execute("SELECT * FROM [dbo].[ODATA_PR]")
        except Exception:  # noqa: BLE001
            return []
        cols = [d[0] for d in cur.description]
        ci = {c.lower(): c for c in cols}
        lo, hi = startdate, enddate + " 23:59:59"
        out = []
        for rec in cur.fetchall():
            row = {c: (str(v).strip() if v is not None else None)
                   for c, v in zip(cols, rec)}
            created = (row.get(ci.get("badat", ""), "")
                       or row.get(ci.get("erdat", ""), "") or "")
            banfn = row.get(ci.get("banfn", ""), "") or ""
            if not banfn:
                continue
            if (lo <= created[:19] <= hi) or (banfn in extra_prs):
                slim = {c: row.get(ci.get(c.lower(), "")) for c in SAP_PR_COLS}
                slim["Banfn"] = banfn
                slim["SRC"] = "odata"
                # SAP processing status of the PR (EBAN-BANPR once the ABAPer maps it):
                # 08 = rejected in the release strategy, 05 = release completed
                slim["Procstat"] = row.get(ci.get("procstat", ""))
                # account assignment category: P (WBS) / Q (project stock) = project, K / A / ... = non-project
                slim["Knttp"] = row.get(ci.get("knttp", ""))
                # SAP stopped returning this row -> deleted in SAP (inferred)
                slim["GONE"] = "1" if row.get(ci.get("missing_since", "")) else "0"
                out.append(slim)
        return out
    finally:
        conn.close()


def _load_odata_po_headers():
    """PO headers aggregated from the live SAP OData table (ODATA_PO,
    filled by odata_sync). Column names come from SAP as-is, so lookups
    are case-insensitive; output uses the same keys as the SAP_PO agg
    (EBELN, BADAT, ...) plus BANFN when the service provides it and
    SRC='odata'. Returns {} if the table doesn't exist yet."""
    try:
        conn = _connect(PR2PO_DB_NAME)
    except Exception:  # noqa: BLE001
        return {}
    try:
        cur = conn.cursor()
        try:
            cur.execute("SELECT * FROM [dbo].[ODATA_PO]")
        except Exception:  # noqa: BLE001
            return {}
        cols = [d[0] for d in cur.description]
        ci = {c.lower(): c for c in cols}

        def g(row, name):
            c = ci.get(name.lower())
            v = row.get(c) if c else None
            return str(v).strip() if v is not None else None

        headers = {}
        for rec in cur.fetchall():
            row = dict(zip(cols, rec))
            ebeln = g(row, "Ebeln")
            if not ebeln:
                continue
            h = headers.setdefault(ebeln, {
                "EBELN": ebeln, "BADAT": None, "AEDAT": None, "FRGZU": None,
                "FRGKE": None, "PROCSTAT": None, "LOEKZ": None, "NAME1": None,
                "BSART": None, "EKGRP": None, "EKNAM": None, "PLANT_DESC": None,
                "TXZ01": None, "NETWR": [], "NETWR_INV": [], "BANFN": None,
                "ITEMS_SEEN": 0, "ITEMS_GONE": 0,
                "SRC": "odata",
            })
            h["ITEMS_SEEN"] += 1
            if row.get(ci.get("missing_since", "")):
                # SAP stopped returning this item -> deleted in SAP (inferred)
                h["ITEMS_GONE"] += 1
            badat = g(row, "Badat")
            if badat and (h["BADAT"] is None or badat < h["BADAT"]):
                h["BADAT"] = badat
            aedat = g(row, "Aedat")
            if aedat and (h["AEDAT"] is None or aedat > h["AEDAT"]):
                h["AEDAT"] = aedat
            for out_key, src in (("FRGZU", "Frgzu"), ("FRGKE", "Frgke"),
                                 ("PROCSTAT", "Procstat"), ("LOEKZ", "Loekz"),
                                 ("NAME1", "Name1"), ("BSART", "Bsart"),
                                 ("EKGRP", "Ekgrp"), ("EKNAM", "Eknam"),
                                 ("PLANT_DESC", "Plant_Desc"), ("TXZ01", "Txz01"),
                                 ("BANFN", "Banfn")):
                v = g(row, src)
                if v:
                    h[out_key] = v
            if h["PLANT_DESC"] is None:
                v = g(row, "PlantDesc") or g(row, "Werks")
                if v:
                    h["PLANT_DESC"] = v
            for out_key, src in (("NETWR", "Netwr"), ("NETWR_INV", "Netwr_Inv")):
                v = g(row, src) or g(row, "NetwrInv" if out_key == "NETWR_INV" else src)
                try:
                    h[out_key].append(float(v) if v else 0.0)
                except ValueError:
                    pass
        for h in headers.values():
            # The entity duplicates PO-level totals onto every item row
            # (all rows identical Netwr = the PO total), so summing inflates
            # values by the item count. All-identical values -> take one;
            # genuinely per-item values -> sum.
            for k in ("NETWR", "NETWR_INV"):
                vals = h[k]
                if len(set(vals)) == 1 and len(vals) > 1:
                    h[k] = f"{vals[0]:.2f}"
                else:
                    h[k] = f"{sum(vals):.2f}"
            h["ITEMS_SEEN"] = str(h["ITEMS_SEEN"])
            h["ITEMS_GONE"] = str(h["ITEMS_GONE"])
            # every item we ever synced has vanished from the SAP feed ->
            # treat the PO as cancelled (deletion indicator equivalent)
            if h["ITEMS_GONE"] == h["ITEMS_SEEN"] and h["ITEMS_GONE"] != "0":
                h["CANCELLED"] = "1"
        return headers
    finally:
        conn.close()


_SAP_PR_RE = re.compile(r"SAP\s*PR\s*(?:No\.?|Number)?\s*[:#\-]?\s*(\d{10})", re.I)


def _sap_pr_of(*texts):
    """SAP PR number a QMS PR was raised against, when QMS gave it its own EPR number
    (e.g. EPR 0000010191 with Scope 'SAP PR: 8160002814 Security Manpower ...')."""
    for t in texts:
        m = _SAP_PR_RE.search(str(t or ""))
        if m:
            return m.group(1)
    return None


def _z(x):
    """number without leading zeros, for QMS numbers stored as 0000010191 vs 10191"""
    return str(x or "").strip().lstrip("0")


def _query_vg(startdate, enddate, epr_set, nfa_set=frozenset()):
    """VendorGlobe rows from the existing synced table: created in the
    window OR matching a SAP PR from the window (covers replication lag,
    and VendorGlobe-only PRs that never came from SAP)."""
    conn = _connect(cfg.DB_NAME)
    try:
        cur = conn.cursor()
        cur.execute(f"SELECT * FROM [dbo].[{cfg.NFATAT_TABLE_NAME}]")
        got = [d[0] for d in cur.description]
        out = []
        lo, hi = startdate, enddate + " 23:59:59"
        z_eprs = {_z(e) for e in epr_set} - {""}
        z_nfas = {_z(n) for n in nfa_set} - {""}
        for r in cur.fetchall():
            d = dict(zip(got, r))
            epr = str(d.get("EPR_No") or "").strip()
            created = str(d.get("PR_Created_Date") or "")
            nfas = {_z(d.get(c)) for c in ("NFA_No", "ENFA_No")} - {""}
            sap_no = _sap_pr_of(d.get("Scope"), d.get("Remarks"), d.get("Subject_Of_NFA"))
            if (lo <= created <= hi) or (epr in epr_set) or (_z(epr) in z_eprs) \
                    or (sap_no and sap_no in epr_set) or (nfas & z_nfas):
                row = {c: (str(d[c]).strip() if d.get(c) is not None else None)
                       for c in VG_COLS if c in d}
                row["SAP_PR_No"] = sap_no
                out.append(row)
        # The NFA TAT report does not contain every QMS PR (e.g. PRs the
        # report's own criteria exclude), while the plain PR report
        # (PRReportHistory, one row per PR_No) has them all. Fall back to
        # it for any QMS PR the NFA table missed, mapping what fields it
        # has - existence alone proves "QMS PR Created".
        have = {str(r.get("EPR_No") or "") for r in out}
        try:
            cur.execute(f"SELECT * FROM [dbo].[{cfg.TABLE_NAME}]")
            pcols = [dsc[0] for dsc in cur.description]
            ci = {c.lower(): c for c in pcols}

            def g(d, *names):
                for n in names:
                    c = ci.get(n.lower())
                    if c is not None and d.get(c) is not None:
                        s = str(d[c]).strip()
                        if s and s.upper() not in ("NA", "NONE", "NULL"):
                            return s
                return None

            for r in cur.fetchall():
                d = dict(zip(pcols, r))
                epr = g(d, "PR_No", "EPR_No") or ""
                if not epr or epr in have:
                    continue
                created = g(d, "PR_Created_Date", "Created_Date", "PR_Date") or ""
                sap_no = _sap_pr_of(g(d, "Scope", "PR_Description", "Description", "Short_Text"), g(d, "Remarks"))
                if not ((lo <= created[:19] <= hi) or (epr in epr_set) or (_z(epr) in z_eprs)
                        or (sap_no and sap_no in epr_set)):
                    continue
                row = {c: None for c in VG_COLS}
                row.update({
                    "EPR_No": epr,
                    "Is_Sap_Pr": g(d, "Is_Sap_Pr") or "1",
                    "PR_Created_Date": created or None,
                    "PRH_Status_Desc": g(d, "PRH_Status_Desc", "PR_Status_Desc", "Status_Desc", "PR_Status", "Status"),
                    "PR_Pending_With": g(d, "PR_Pending_With", "Pending_With"),
                    "PR_Pending_Since": g(d, "PR_Pending_Since", "Pending_Since"),
                    "Project_Name": g(d, "Project_Name", "Project"),
                    "PRH_Category_Name": g(d, "PRH_Category_Name", "Category_Name", "Category"),
                    "Scope": g(d, "Scope", "PR_Description", "Description", "Short_Text"),
                    "PR_Budget": g(d, "PR_Budget", "Budget"),
                    "Amount_Including_Tax": g(d, "Amount_Including_Tax", "Amount", "PR_Amount"),
                    "Vendor_Name": g(d, "Vendor_Name", "Vendor"),
                    "NFA_No": g(d, "NFA_No"),
                    "NFA_Created_Date": g(d, "NFA_Created_Date"),
                    "NFA_Status_Desc": g(d, "NFA_Status_Desc"),
                    "NFA_Pending_With": g(d, "NFA_Pending_With"),
                })
                row["VG_SRC"] = "pr_report"
                row["SAP_PR_No"] = sap_no
                out.append(row)
        except Exception:  # noqa: BLE001  (fallback table optional)
            pass
        return out
    finally:
        conn.close()


def _newest(cur, table, cols):
    """(newest date string, age in days) over the first existing column."""
    cur.execute("SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_NAME = ?", table)
    have = {r[0].lower(): r[0] for r in cur.fetchall()}
    col = next((have[c.lower()] for c in cols if c.lower() in have), None)
    if not col:
        return None, None
    # OData values are stored as text '2026-09-18 00:00:00'; mirror ones are typed
    cur.execute(f"SELECT MAX(TRY_CAST(LEFT(CAST([{col}] AS NVARCHAR(30)), 10) AS date)) FROM [dbo].[{table}]")
    d = cur.fetchone()[0]
    if not d:
        return None, None
    return str(d), (date.today() - d).days


def _sync_freshness():
    """Freshness of every SAP table on .28 plus the live loop's heartbeat.
    Live source = SAP OData (odata_sync); SAP_PR / SAP_PO are the retired
    SWDBIDB mirror (history only) unless VG_SAP_SYNC_ENABLED=1."""
    import sap_sync
    mirror_on = getattr(sap_sync, "ENABLED", True)
    out = {"source": "sap_bi_mirror" if mirror_on else "sap_odata"}
    try:
        conn = _connect(PR2PO_DB_NAME)
        try:
            cur = conn.cursor()
            cur.execute("SELECT name FROM sys.tables")
            tables = {r[0] for r in cur.fetchall()}
            for t in ("SAP_PR", "SAP_PO", "ODATA_PR", "ODATA_PO"):
                if t not in tables:
                    continue
                cur.execute(f"SELECT DATEDIFF(second, MAX(fetched_at), SYSDATETIME()), COUNT(*) FROM [dbo].[{t}]")
                age, n = cur.fetchone()
                out[t] = {"rows": n, "last_sync_age_s": age}
            # newest PR across the live table and the history mirror (Badat = PR date)
            best = (None, None, None)
            for t in ("ODATA_PR", "SAP_PR"):
                if t in tables:
                    d, a = _newest(cur, t, ("Badat", "Erdat"))
                    if d and (best[0] is None or d > best[0]):
                        best = (d, a, t)
            if "ODATA_PO" in tables:
                d, a = _newest(cur, "ODATA_PO", ("Badat", "Aedat"))
                out["ODATA_PO"].update({"newest_po_date": d, "newest_po_age_days": a})
            # the banner reads SAP_PR.newest_pr_*: keep that shape, say where it came from
            out.setdefault("SAP_PR", {"rows": 0, "last_sync_age_s": None})
            out["SAP_PR"].update({"newest_pr_date": best[0], "newest_pr_age_days": best[1], "newest_pr_from": best[2]})
            out["pr_live"] = "ODATA_PR" in tables
            # live SAP /sap/zpr2po table (zpr2po_sync, every 5 min) supersedes the Gateway OData
            if "SAP_PR2PO" in tables:
                cur.execute("SELECT COUNT(*), DATEDIFF(second, MAX(FETCHED_AT), SYSDATETIME()), "
                            "MAX(CASE WHEN PR_DATE NOT LIKE '0000%' THEN PR_DATE END) FROM [dbo].[SAP_PR2PO]")
                n, age, newest = cur.fetchone()
                if n:
                    out["source"], out["pr_live"] = "sap_zpr2po", True
                    out["SAP_PR2PO"] = {"rows": n, "last_sync_age_s": age}
                    if newest:
                        from datetime import date as _d
                        try:
                            out["SAP_PR"].update({"newest_pr_date": newest[:10], "newest_pr_from": "SAP_PR2PO",
                                                  "newest_pr_age_days": (_d.today() - _d.fromisoformat(newest[:10])).days})
                        except ValueError:
                            pass
        finally:
            conn.close()
    except Exception as e:  # noqa: BLE001
        out["error"] = str(e)
    # heartbeat of whichever loop is live — the true "synced X ago"
    try:
        from datetime import datetime as _dt
        if out.get("source") == "sap_zpr2po":
            import zpr2po_sync
            iso = lambda v: _dt.fromisoformat(v) if isinstance(v, str) and v else v  # noqa: E731
            st = {k: iso(v) if k in ("last_ok", "last_run", "last_full_ok", "last_error_at") else v
                  for k, v in zpr2po_sync.STATUS.items()}
        elif mirror_on:
            st = sap_sync.STATUS
        else:
            import odata_sync
            st = odata_sync.STATUS
        now = _dt.now()
        age = lambda t: int((now - t).total_seconds()) if t else None   # noqa: E731
        out["loop"] = {
            "name": "zpr2po_sync" if out.get("source") == "sap_zpr2po" else "sap_sync" if mirror_on else "odata_sync",
            "running": st.get("running"), "last_ok_age_s": age(st.get("last_ok")), "last_run_age_s": age(st.get("last_run")),
            "last_full_ok_age_s": age(st.get("last_full_ok")),
            "last_error": st.get("last_error"), "last_error_age_s": age(st.get("last_error_at")), "results": st.get("results"),
        }
    except Exception as e:  # noqa: BLE001
        out["loop"] = {"running": False, "error": str(e)}
    return out


def register(app):
    @app.after_request
    def _pr2po_cors(resp):
        # The DASHBOARD_SWD SPA (port 3000) fetches these endpoints
        # cross-origin; data is read-only and already on the intranet.
        if request.path.startswith("/pr2po"):
            resp.headers["Access-Control-Allow-Origin"] = "*"
            resp.headers["Access-Control-Allow-Headers"] = "*"
        return resp

    @app.route("/pr2po/health")
    def pr2po_health():
        import pyodbc
        status = {"pr2po_db": None, "vg_db": None, "sap_source": None,
                  "odata_source": None, "sync": _sync_freshness()}
        for key, db in (("pr2po_db", PR2PO_DB_NAME), ("vg_db", cfg.DB_NAME)):
            try:
                _connect(db).close()
                status[key] = "ok"
            except Exception as e:  # noqa: BLE001
                status[key] = f"error: {e}"
        if getattr(sap_sync, "ENABLED", True):
            try:
                c = pyodbc.connect(sap_sync._sap_connection_string(), timeout=5)
                c.close()
                status["sap_source"] = "ok"
            except Exception as e:  # noqa: BLE001
                status["sap_source"] = f"error: {e}"
        else:
            status["sap_source"] = "retired (SWDBIDB erased) - SAP_PR/SAP_PO kept as history"
        try:
            import odata_sync
            status["odata_source"] = odata_sync.ping()
        except Exception as e:  # noqa: BLE001
            status["odata_source"] = f"error: {e}"
        ok = status["pr2po_db"] == "ok" and status["vg_db"] == "ok"
        return jsonify({"ok": ok, **status})

    import threading as _th
    import time as _time
    from flask import Response as _Resp
    _data_cache, _data_lock = {}, _th.Lock()

    @app.route("/pr2po/data")
    def pr2po_data():
        """Cached for 2 minutes per date range (and per SAP sync); only one build runs at a
        time - other requests wait for it and reuse the result instead of jamming the API."""
        enddate = request.args.get("enddate") or date.today().isoformat()
        startdate = request.args.get("startdate") or (date.today() - timedelta(days=90)).isoformat()
        try:
            import zpr2po_sync
            ver = zpr2po_sync._VER[0]
        except Exception:  # noqa: BLE001
            ver = 0
        key = (startdate, enddate)
        hit = _data_cache.get(key)
        if hit and hit[0] == ver and _time.time() - hit[1] < 120:
            return _Resp(hit[2], mimetype="application/json")
        with _data_lock:
            hit = _data_cache.get(key)
            if hit and hit[0] == ver and _time.time() - hit[1] < 120:
                return _Resp(hit[2], mimetype="application/json")
            resp = _pr2po_data_build(startdate, enddate)
            if isinstance(resp, tuple):          # error path: (jsonify(...), 200) - not cached
                return resp
            body = resp.get_data()
            if True:
                if len(_data_cache) > 20:
                    _data_cache.clear()
                _data_cache[key] = (ver, _time.time(), body)
            return _Resp(body, mimetype="application/json")

    def _pr2po_data_build(startdate, enddate):
        try:

            # VendorGlobe first: its window EPRs widen the SAP fetch
            # (two-way match), then the SAP PR set widens VG in return.
            vg_window = None
            for _attempt in range(2):   # one retry if picked as deadlock victim
                try:
                    vg_window = _query_vg(startdate, enddate, set())
                    break
                except Exception as e:  # noqa: BLE001
                    if _attempt == 0 and ("1205" in str(e) or "40001" in str(e)):
                        import time as _t
                        _t.sleep(0.5)
                        continue
                    raise
            # QMS PRs carry the SAP PR either as their own number or in the Scope text ('SAP PR: 81...')
            vg_eprs = {str(r.get("EPR_No") or "") for r in vg_window} | {r["SAP_PR_No"] for r in vg_window if r.get("SAP_PR_No")}

            sap_error = None
            sap_pr, sap_po = [], []
            try:
                sap_pr, sap_po = _query_sap_local(startdate, enddate, vg_eprs)
            except Exception as e:  # noqa: BLE001
                sap_error = str(e)

            # Live SAP OData PRs win over the stale SWDBIDB mirror,
            # keyed per line (Banfn, Bnfpo); mirror keeps pre-OData history.
            # SAP legs: the live /sap/zpr2po table (synced every 5 min) when it has data,
            # else the old Gateway OData tables
            zp_pr, zp_po = [], {}
            try:
                import zpr2po_sync
                # every PR / PO the page shows (window, QMS, or old mirror) gets its live row,
                # whatever its date - so mirror-only PRs also get release levels / pending-with
                mirror_prs = {str(r.get("Banfn") or "") for r in sap_pr}
                mirror_pos = {str(r.get("Ebeln") or "") for r in sap_pr} | {str(p.get("EBELN") or "") for p in sap_po}
                zp_pr, zp_po = zpr2po_sync.legacy(startdate, enddate, vg_eprs | mirror_prs, mirror_pos)
            except Exception:  # noqa: BLE001
                pass
            odata_pr = zp_pr or _load_odata_pr(startdate, enddate, vg_eprs)
            if odata_pr:
                nk = lambda r: (str(r.get("Banfn") or ""), str(r.get("Bnfpo") or "").lstrip("0"))  # noqa: E731
                live_keys = {nk(r) for r in odata_pr}
                live_prs = {k[0] for k in live_keys}
                # live wins per line; a PR the live feed has drops all its mirror lines
                sap_pr = [r for r in sap_pr
                          if nk(r) not in live_keys and nk(r)[0] not in live_prs] + odata_pr

            epr_set = {r["Banfn"] for r in sap_pr if r.get("Banfn")}
            # QMS PR / NFA numbers SAP keeps on the PO (QMS_PR_NO, ENFA_NO) also link VendorGlobe
            pr_ebelns = {e for r in sap_pr for e in (r.get("Ebelns") or [r.get("Ebeln")]) if e}
            qms_nos, nfa_nos = set(), set()
            for eb, h in (zp_po or {}).items():
                if eb in pr_ebelns or any(b in epr_set for b in (h.get("BANFNS") or []) if b):
                    if h.get("QMS_PR_NO"):
                        qms_nos.add(str(h["QMS_PR_NO"]).strip())
                    if h.get("ENFA_NO"):
                        nfa_nos.add(str(h["ENFA_NO"]).strip())
            vg = _query_vg(startdate, enddate, epr_set | qms_nos, nfa_nos)

            # Merge live SAP OData POs over the (stale) SWDBIDB mirror:
            # - linked to a fetched PR line via Ebeln, or
            # - linked to any journey PR via Banfn (fresh POs whose PRs
            #   are missing from the stale mirror still attach this way).
            odata = zp_po or _load_odata_po_headers()
            linked_ebeln = {e for r in sap_pr for e in (r.get("Ebelns") or [r.get("Ebeln")]) if e}
            all_prs = epr_set | vg_eprs | {str(v.get("EPR_No") or "") for v in vg} | {v["SAP_PR_No"] for v in vg if v.get("SAP_PR_No")}
            merged = {p["EBELN"]: p for p in sap_po}
            for eb, h in odata.items():
                if eb in linked_ebeln or any(b in all_prs for b in (h.get("BANFNS") or [h.get("BANFN")]) if b):
                    merged[eb] = h  # live SAP wins over the mirror
            sap_po_out = list(merged.values())
            banfn_present = any(h.get("BANFN") for h in odata.values())

            return jsonify({
                "ok": True,
                "meta": {
                    "startdate": startdate, "enddate": enddate,
                    "sap_pr_lines": len(sap_pr), "sap_po": len(sap_po_out),
                    "odata_po_headers": len(odata), "banfn_in_odata": banfn_present,
                    "odata_pr_lines": len(odata_pr),
                    "sap_source": "zpr2po (live, every 5 min)" if zp_pr else "odata",
                    "vg_rows": len(vg), "sap_error": sap_error,
                    "sync": _sync_freshness(),
                },
                "sap_pr": sap_pr, "sap_po": sap_po_out, "vg": vg,
            })
        except Exception as e:  # noqa: BLE001
            return jsonify({"ok": False, "error": str(e)}), 200

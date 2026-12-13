import os
import json
import sqlite3
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Dict, List, Tuple
from urllib.parse import parse_qs, urlparse
import threading


def resolve_db_path() -> str:
    env_path = (os.environ.get("ADMIN_DB_PATH") or "").strip()
    candidates = [p for p in [env_path, "/data/admin_history.db", "./data/admin_history.db", "./admin_history.db"] if p]
    for path in candidates:
        parent = os.path.dirname(path) or "."
        try:
            os.makedirs(parent, exist_ok=True)
            test_file = os.path.join(parent, ".write_test")
            with open(test_file, "w", encoding="utf-8") as f:
                f.write("ok")
            os.remove(test_file)
            return path
        except OSError:
            continue
    return "admin_history.db"


DB_PATH = resolve_db_path()
ADMIN_KEY = os.environ.get("ADMIN_KEY", "admin123")
PORT = int(os.environ.get("PORT", "10000"))

db_lock = threading.Lock()


def get_conn() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    return conn


def init_db() -> None:
    with db_lock:
        conn = get_conn()
        try:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS history_logs (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    created_at TEXT NOT NULL,
                    worker TEXT NOT NULL DEFAULT 'Worker_1',
                    account_email TEXT NOT NULL DEFAULT '',
                    account_password TEXT NOT NULL DEFAULT '',
                    group_name TEXT NOT NULL DEFAULT '',
                    test_email TEXT NOT NULL DEFAULT '',
                    members_count INTEGER NOT NULL DEFAULT 0,
                    members_json TEXT NOT NULL DEFAULT '[]',
                    status TEXT NOT NULL DEFAULT 'COMPLETED',
                    raw_json TEXT NOT NULL DEFAULT '{}'
                )
                """
            )
            conn.commit()
        finally:
            conn.close()


init_db()


def normalize_members(members_val: Any) -> List[str]:
    if isinstance(members_val, list):
        return [str(x).strip() for x in members_val if str(x).strip()]
    if isinstance(members_val, str):
        parts = [p.strip() for p in members_val.replace("\r", "\n").replace(",", "\n").split("\n")]
        return [p for p in parts if p]
    return []


def split_credential(email: str, password: str, credential: str) -> Tuple[str, str]:
    em = (email or "").strip()
    pw = (password or "").strip()
    cred = (credential or "").strip()
    if cred and ":" in cred:
        left, right = cred.split(":", 1)
        if not em:
            em = left.strip()
        if not pw:
            pw = right.strip()
    elif cred and not em:
        em = cred
    return em, pw


def insert_log(raw_body: Dict[str, Any]) -> Tuple[int, str]:
    worker = str(raw_body.get("worker") or "Worker_1").strip() or "Worker_1"
    acc_email, acc_pass = split_credential(
        str(raw_body.get("account_email") or ""),
        str(raw_body.get("account_password") or ""),
        str(raw_body.get("account_credential") or ""),
    )
    group_name = str(raw_body.get("group_name") or "").strip()
    test_email = str(raw_body.get("test_email") or "").strip()
    status = str(raw_body.get("status") or "COMPLETED").strip() or "COMPLETED"
    created_at = str(raw_body.get("timestamp") or "").strip() or datetime.now().strftime("%Y-%m-%d %I:%M:%S %p")

    members = normalize_members(raw_body.get("members"))
    raw_cnt = raw_body.get("members_count")
    try:
        members_count = int(raw_cnt) if raw_cnt is not None else len(members)
    except Exception:
        members_count = len(members)

    with db_lock:
        conn = get_conn()
        try:
            cur = conn.execute(
                """
                INSERT INTO history_logs (
                    created_at, worker, account_email, account_password,
                    group_name, test_email, members_count, members_json, status, raw_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    created_at,
                    worker,
                    acc_email,
                    acc_pass,
                    group_name,
                    test_email,
                    members_count,
                    json.dumps(members, ensure_ascii=False),
                    status,
                    json.dumps(raw_body, ensure_ascii=False),
                ),
            )
            conn.commit()
            row_id = int(cur.lastrowid or 0)
        finally:
            conn.close()

    return row_id, created_at


def query_rows(worker: str = "", account: str = "", search: str = "", limit: int = 5000) -> List[Dict[str, Any]]:
    sql = "SELECT * FROM history_logs WHERE 1=1"
    params: List[Any] = []

    if worker and worker != "ALL":
        sql += " AND worker = ?"
        params.append(worker)
    if account and account != "ALL":
        sql += " AND account_email = ?"
        params.append(account)
    if search and search.strip():
        s = f"%{search.strip()}%"
        sql += " AND (account_email LIKE ? OR account_password LIKE ? OR group_name LIKE ? OR members_json LIKE ? OR worker LIKE ? OR status LIKE ?)"
        params.extend([s, s, s, s, s, s])

    sql += " ORDER BY id ASC LIMIT ?"
    params.append(limit)

    with db_lock:
        conn = get_conn()
        try:
            cur = conn.execute(sql, params)
            out: List[Dict[str, Any]] = []
            for r in cur.fetchall():
                try:
                    m_list = json.loads(r["members_json"] or "[]")
                except Exception:
                    m_list = []
                out.append({
                    "id": r["id"],
                    "created_at": r["created_at"],
                    "worker": r["worker"],
                    "account_email": r["account_email"],
                    "account_password": r["account_password"],
                    "group_name": r["group_name"],
                    "test_email": r["test_email"],
                    "members_count": r["members_count"],
                    "members": m_list,
                    "status": r["status"],
                })
            return out
        finally:
            conn.close()


def build_grouped_account_blocks(rows: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    account_map: Dict[str, Dict[str, Any]] = {}
    order: List[str] = []

    for r in rows:
        em = (r.get("account_email") or "").strip()
        pw = (r.get("account_password") or "").strip()
        st = (r.get("status") or "").strip()
        grp = (r.get("group_name") or "").strip()
        members = r.get("members") or []
        cnt = int(r.get("members_count") or len(members) or 0)
        ts = r.get("created_at") or ""
        worker = r.get("worker") or "Worker_1"

        if not em and st == "PING":
            continue

        key = f"{em}||{pw}" if em else f"row_{r.get('id')}"
        if key not in account_map:
            account_map[key] = {
                "account_email": em,
                "account_password": pw,
                "account_line": f"{em}:{pw}" if (em and pw) else (em or "N/A"),
                "workers": [],
                "latest_time": ts,
                "statuses": [],
                "group_names": [],
                "groups": [],
                "all_emails": [],
                "total_groups": 0,
                "total_members": 0,
            }
            order.append(key)

        block = account_map[key]
        if worker and worker not in block["workers"]:
            block["workers"].append(worker)
        if st and st not in block["statuses"]:
            block["statuses"].append(st)
        if ts:
            block["latest_time"] = ts

        if grp:
            block["group_names"].append(grp)
            block["groups"].append({
                "id": r.get("id"),
                "time": ts,
                "worker": worker,
                "group_name": grp,
                "count": cnt,
                "members": members,
                "status": st,
            })
            block["total_groups"] += 1
            block["total_members"] += cnt
            for m in members:
                if m not in block["all_emails"]:
                    block["all_emails"].append(m)

    return [account_map[k] for k in order]


def format_exact_account_txt(blocks: List[Dict[str, Any]]) -> str:
    lines: List[str] = []
    for b in blocks:
        lines.append(f"Account: {b['account_line']}")
        lines.append(f"Total Groups Created: {b['total_groups']}")
        lines.append(f"Date: {b['latest_time']}")
        lines.append("-" * 44)
        lines.append("Group Names:")
        if b["group_names"]:
            for g_name in b["group_names"]:
                lines.append(g_name)
        else:
            lines.append("(None)")
        lines.append("-" * 44)
        lines.append("")
    return "\n".join(lines).strip() + ("\n" if lines else "")


ADMIN_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8" />
<meta name="viewport" content="width=device-width, initial-scale=1.0" />
<title>Account & Group Names Admin Panel</title>
<style>
  * { box-sizing: border-box; font-family: Consolas, 'Segoe UI', monospace; }
  body { margin: 0; background: #0f172a; color: #e2e8f0; }
  .wrap { max-width: 1120px; margin: 0 auto; padding: 18px; }
  .top { display: flex; flex-wrap: wrap; justify-content: space-between; align-items: center; gap: 12px; margin-bottom: 14px; }
  h1 { margin: 0; font-size: 18px; color: #38bdf8; }
  .auth-box { display: flex; gap: 8px; align-items: center; }
  input, select, button {
    background: #1e293b; color: #f8fafc; border: 1px solid #334155;
    border-radius: 6px; padding: 7px 11px; font-size: 13px;
  }
  button { cursor: pointer; font-weight: 700; background: #0284c7; border-color: #0284c7; }
  button:hover { background: #0369a1; }
  button.dl { background: #059669; border-color: #059669; }
  button.dl:hover { background: #047857; }
  button.copy-btn { background: #334155; border-color: #475569; padding: 5px 10px; font-size: 12px; }
  .stats { display: grid; grid-template-columns: repeat(auto-fit, minmax(170px, 1fr)); gap: 10px; margin-bottom: 14px; }
  .card { background: #1e293b; border: 1px solid #334155; border-radius: 8px; padding: 12px; }
  .card .k { font-size: 11px; color: #94a3b8; }
  .card .v { font-size: 22px; font-weight: 700; color: #38bdf8; margin-top: 4px; }
  .filters { display: flex; flex-wrap: wrap; gap: 10px; margin-bottom: 14px; }
  .acc-box {
    background: #1e293b; border: 1px solid #334155; border-radius: 8px;
    padding: 14px 16px; margin-bottom: 12px;
  }
  .acc-top { display: flex; flex-wrap: wrap; justify-content: space-between; align-items: flex-start; gap: 10px; }
  pre.clean-block {
    margin: 0; white-space: pre-wrap; font-size: 13.5px; line-height: 1.45; color: #f8fafc;
  }
</style>
</head>
<body>
<div class="wrap">
  <div class="top">
    <h1>Account & Group Names History</h1>
    <div class="auth-box">
      <input id="adminKey" type="password" placeholder="Admin Key" value="admin123" />
      <button onclick="loadData()">Refresh</button>
      <button class="dl" onclick="downloadTxt()">⬇ Download TXT</button>
    </div>
  </div>

  <div class="stats">
    <div class="card"><div class="k">TOTAL ACCOUNTS</div><div class="v" id="sAcc">0</div></div>
    <div class="card"><div class="k">TOTAL GROUPS CREATED</div><div class="v" id="sGrp" style="color:#facc15">0</div></div>
    <div class="card"><div class="k">AUTO REFRESH</div><div class="v" style="font-size:14px;color:#4ade80">Every 3s</div></div>
  </div>

  <div class="filters">
    <select id="fWorker" onchange="loadData()"><option value="ALL">All Workers</option></select>
    <select id="fAccount" onchange="loadData()"><option value="ALL">All Accounts</option></select>
    <input id="fSearch" type="text" placeholder="Search account or group name..." oninput="loadData()" style="min-width:250px" />
  </div>

  <div id="content"></div>
</div>

<script>
function getKey() {
  return document.getElementById('adminKey').value.trim();
}

function copyText(txt) {
  navigator.clipboard.writeText(txt);
}

function renderAccountBlock(b) {
  const gNames = (b.group_names && b.group_names.length) ? b.group_names.join('\\n') : '(None)';
  return [
    `Account: ${b.account_line}`,
    `Total Groups Created: ${b.total_groups}`,
    `Date: ${b.latest_time}`,
    `--------------------------------------------`,
    `Group Names:`,
    gNames,
    `--------------------------------------------`
  ].join('\\n');
}

async function loadData() {
  const key = encodeURIComponent(getKey());
  const worker = encodeURIComponent(document.getElementById('fWorker').value || 'ALL');
  const account = encodeURIComponent(document.getElementById('fAccount').value || 'ALL');
  const search = encodeURIComponent(document.getElementById('fSearch').value || '');

  const res = await fetch(`/api/history?key=${key}&worker=${worker}&account=${account}&search=${search}`);
  if (!res.ok) {
    document.getElementById('content').innerHTML = '<div class="card">Enter valid admin key (default: admin123).</div>';
    return;
  }
  const data = await res.json();

  document.getElementById('sAcc').textContent = data.summary.total_accounts;
  document.getElementById('sGrp').textContent = data.summary.total_groups;

  const wSel = document.getElementById('fWorker');
  const curW = wSel.value;
  wSel.innerHTML = '<option value="ALL">All Workers</option>' + data.filters.workers.map(w => `<option value="${w}">${w}</option>`).join('');
  if ([...wSel.options].some(o => o.value === curW)) wSel.value = curW;

  const aSel = document.getElementById('fAccount');
  const curA = aSel.value;
  aSel.innerHTML = '<option value="ALL">All Accounts</option>' + data.filters.accounts.map(a => `<option value="${a}">${a}</option>`).join('');
  if ([...aSel.options].some(o => o.value === curA)) aSel.value = curA;

  const blocks = data.grouped_accounts || [];
  if (!blocks.length) {
    document.getElementById('content').innerHTML = '<div class="card">No account history yet.</div>';
    return;
  }

  document.getElementById('content').innerHTML = blocks.map(b => {
    const txt = renderAccountBlock(b);
    const escaped = txt.replace(/\\\\/g, '\\\\\\\\').replace(/'/g, "\\\\'").replace(/\\n/g, '\\\\n');
    return `
      <div class="acc-box">
        <div class="acc-top">
          <pre class="clean-block">${txt}</pre>
          <button class="copy-btn" onclick="copyText('${escaped}')">Copy Block</button>
        </div>
      </div>
    `;
  }).join('');
}

function downloadTxt() {
  const key = encodeURIComponent(getKey());
  const worker = encodeURIComponent(document.getElementById('fWorker').value || 'ALL');
  const account = encodeURIComponent(document.getElementById('fAccount').value || 'ALL');
  const search = encodeURIComponent(document.getElementById('fSearch').value || '');
  window.location.href = `/api/export.txt?key=${key}&worker=${worker}&account=${account}&search=${search}`;
}

loadData();
setInterval(loadData, 3000);
</script>
</body>
</html>
"""


class AdminHandler(BaseHTTPRequestHandler):
    def _send_json(self, code: int, obj: Dict[str, Any]) -> None:
        raw = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def _send_text(self, code: int, text: str, content_type: str = "text/plain; charset=utf-8", filename: str = "") -> None:
        raw = text.encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", content_type)
        if filename:
            self.send_header("Content-Disposition", f'attachment; filename="{filename}"')
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self) -> None:
        parsed = urlparse(self.path)
        path = parsed.path
        qs = parse_qs(parsed.query)

        if path == "/":
            self._send_json(200, {"status": "ok", "admin_url": "/admin"})
            return

        if path == "/admin":
            self._send_text(200, ADMIN_HTML, content_type="text/html; charset=utf-8")
            return

        if path in ("/api/history", "/api/export.txt"):
            key = (qs.get("key", [""])[0] or "").strip()
            if key != ADMIN_KEY:
                self._send_json(401, {"detail": "Invalid admin key"})
                return

            worker = (qs.get("worker", ["ALL"])[0] or "ALL").strip()
            account = (qs.get("account", ["ALL"])[0] or "ALL").strip()
            search = (qs.get("search", [""])[0] or "").strip()

            rows = query_rows(worker=worker, account=account, search=search, limit=5000)
            blocks = build_grouped_account_blocks(rows)

            if path == "/api/export.txt":
                txt_body = format_exact_account_txt(blocks)
                self._send_text(200, txt_body, filename="ACCOUNTS_AND_GROUP_NAMES.txt")
                return

            with db_lock:
                conn = get_conn()
                try:
                    workers = [r[0] for r in conn.execute("SELECT DISTINCT worker FROM history_logs WHERE worker != '' ORDER BY worker ASC").fetchall()]
                    accounts = [r[0] for r in conn.execute("SELECT DISTINCT account_email FROM history_logs WHERE account_email != '' ORDER BY account_email ASC").fetchall()]
                finally:
                    conn.close()

            total_groups = sum(b["total_groups"] for b in blocks)
            total_members = sum(b["total_members"] for b in blocks)

            self._send_json(200, {
                "ok": True,
                "summary": {
                    "total_accounts": len(blocks),
                    "total_groups": total_groups,
                    "total_members": total_members,
                    "total_rows": len(rows),
                },
                "filters": {
                    "workers": workers,
                    "accounts": accounts,
                },
                "grouped_accounts": blocks,
                "rows": rows,
            })
            return

        self._send_json(404, {"detail": "Not found"})

    def do_POST(self) -> None:
        parsed = urlparse(self.path)
        if parsed.path != "/api/push":
            self._send_json(404, {"detail": "Not found"})
            return

        length = int(self.headers.get("Content-Length", "0") or "0")
        body_bytes = self.rfile.read(length) if length > 0 else b"{}"
        try:
            payload = json.loads(body_bytes.decode("utf-8"))
            if not isinstance(payload, dict):
                payload = {}
        except Exception:
            payload = {}

        row_id, created_at = insert_log(payload)
        self._send_json(200, {"ok": True, "id": row_id, "timestamp": created_at})

    def log_message(self, format: str, *args: Any) -> None:
        return


def main() -> None:
    server = ThreadingHTTPServer(("0.0.0.0", PORT), AdminHandler)
    print(f"Admin server listening on 0.0.0.0:{PORT} | DB: {DB_PATH}")
    server.serve_forever()


if __name__ == "__main__":
    main()

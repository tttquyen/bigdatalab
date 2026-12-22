#!/usr/bin/env python3
"""Chấm tự động bài thực hành CT482 trên repo GitHub của sinh viên.

  python3 cham_bai.py dong-bo [--nhan-loi-moi]      # liệt kê + clone/cập nhật repo sinh viên
  python3 cham_bai.py cham --buoi 0 1 2 [--gio-push] # chấm, xuất ket-qua/buoiN.csv|.xlsx + phản hồi

Cần: git, docker + image bigdata-lab:2026.10 (chấm Buổi 2), token GitHub của GV
(biến GITHUB_TOKEN hoặc `gh auth login`). Token chỉ truyền qua biến môi trường, không ghi ra tệp.
Mã của sinh viên chạy trong container không mạng, giới hạn RAM/CPU/thời gian.
"""
import argparse, concurrent.futures as cf, csv, datetime as dt, json, os, re, shutil, subprocess, sys
import tomllib, urllib.request, urllib.error
from pathlib import Path

GOC = Path(__file__).resolve().parent
API = "https://api.github.com"
MSSV_RE = re.compile(r"([A-Z]\d{7}|[A-Z]{2}\d{2}V\d[A-Z]\d{3})")
TZ = dt.timezone(dt.timedelta(hours=7))

# ----------------------------------------------------------------------------- tiện ích
def cau_hinh():
    with open(GOC / "cham-bai.toml", "rb") as f:
        c = tomllib.load(f)
    for k in ("thu_muc_bai", "thu_muc_ket_qua", "du_lieu", "gen_data"):
        c[k] = (GOC / c[k]).resolve()
    return c

def token():
    t = os.environ.get("CHAM_TOKEN", "")
    if not t and shutil.which("gh"):  # trong Codespaces, GITHUB_TOKEN chỉ có quyền trên repo hiện tại → dùng phiên `gh auth login`
        env = {k: v for k, v in os.environ.items() if k not in ("GITHUB_TOKEN", "GH_TOKEN")}
        t = subprocess.run(["gh", "auth", "token"], capture_output=True, text=True, env=env).stdout.strip()
    if not t and not os.environ.get("CODESPACES"):
        t = os.environ.get("GITHUB_TOKEN") or os.environ.get("GH_TOKEN") or ""
    if not t:
        sys.exit("Thiếu token GitHub của GV: chạy `unset GITHUB_TOKEN; gh auth login` (hoặc đặt CHAM_TOKEN).")
    return t

def api(path, tok, method="GET"):
    """GET có phân trang; trả list/dict."""
    url, out = (path if path.startswith("http") else API + path), None
    while url:
        req = urllib.request.Request(url, method=method, headers={
            "Authorization": f"Bearer {tok}", "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28"})
        with urllib.request.urlopen(req, timeout=60) as r:
            body = r.read(); data = json.loads(body) if body else None
            nxt = re.search(r'<([^>]+)>;\s*rel="next"', r.headers.get("Link", ""))
        if isinstance(data, list):
            out = (out or []) + data; url = nxt.group(1) if nxt else None
        else:
            return data
    return out

def git(args, cwd=None, tok=None):
    pre = ["git"]
    if tok:  # helper chỉ sống trong lệnh này; vô hiệu helper toàn cục (vd. store --file) để không ghi token ra đĩa
        pre += ["-c", "credential.helper=",
                "-c", "credential.helper=!f() { echo username=x-access-token; echo \"password=$GH_TOKEN_CHAM\"; }; f"]
    env = dict(os.environ, GH_TOKEN_CHAM=tok or "", GIT_TERMINAL_PROMPT="0")
    return subprocess.run(pre + args, cwd=cwd, capture_output=True, text=True, env=env)

def ten_thu_muc(full): return full.replace("/", "__")

def mssv_tu_ten(repo):
    m = MSSV_RE.search(repo.upper()); return m.group(1) if m else ""

# ----------------------------------------------------------------------------- đồng bộ
def dong_bo(c, nhan_loi_moi):
    tok = token(); tt = c["tien_to_repo"].lower()
    if nhan_loi_moi:
        for inv in api("/user/repository_invitations?per_page=100", tok) or []:
            name = inv["repository"]["full_name"]
            if tt in name.lower():
                api(f"/user/repository_invitations/{inv['id']}", tok, method="PATCH"); print("Đã nhận lời mời:", name)
    repos = [dict(r, collab=True) for r in api("/user/repos?affiliation=collaborator&per_page=100", tok)
             if tt in r["full_name"].lower() and r["full_name"] not in c["bo_qua"]]
    co = {r["full_name"].lower() for r in repos}
    for full in c.get("them_repo", []):  # repo đọc được nhưng GV chưa là collaborator (Public, sai tên, lời mời hết hạn)
        if full.lower() in co: continue
        try: repos.append(dict(api(f"/repos/{full}", tok), collab=False))
        except urllib.error.HTTPError as e: print(f"  Không đọc được {full}: HTTP {e.code} (repo Private và chưa mời GV?)")
    c["thu_muc_bai"].mkdir(parents=True, exist_ok=True)
    ds = []
    def mot(r):
        d = c["thu_muc_bai"] / ten_thu_muc(r["full_name"])
        if (d / ".git").exists():
            p = git(["pull", "-q", "--ff-only"], cwd=d, tok=tok)
            if p.returncode:  # sinh viên force-push: lấy lại đúng nhánh mặc định
                git(["fetch", "-q", "origin"], cwd=d, tok=tok); p = git(["reset", "-q", "--hard", "origin/HEAD"], cwd=d)
        else:
            p = git(["clone", "-q", r["clone_url"], str(d)], tok=tok)
        return {"repo": r["full_name"], "private": r["private"], "pushed_at": r["pushed_at"], "collab": r["collab"],
                "ok": p.returncode == 0, "loi": p.stderr.strip()[-200:]}
    with cf.ThreadPoolExecutor(8) as ex:
        ds = list(ex.map(mot, repos))
    (c["thu_muc_bai"] / "danh-sach.json").write_text(json.dumps(ds, ensure_ascii=False, indent=1))
    loi = [x for x in ds if not x["ok"]]
    print(f"{len(ds)} repo ({len(ds)-len(loi)} đồng bộ được).", *(f"\n  LỖI {x['repo']}: {x['loi']}" for x in loi))

# ----------------------------------------------------------------------------- thông tin commit
def commit_cuoi(d, thu_muc):
    p = git(["log", "-1", "--format=%H|%cI|%s", "--", thu_muc], cwd=d)
    if not p.stdout.strip(): return None
    h, t, s = p.stdout.strip().split("|", 2)
    n = git(["rev-list", "--count", "HEAD", "--", thu_muc], cwd=d).stdout.strip()
    return {"sha": h, "thoi_gian": t, "thong_diep": s, "so_commit": int(n or 0)}

def gio_push(repo, d, sha, tok, cache={}):
    """Thời điểm GitHub nhận commit (theo PushEvent, giữ 90 ngày). Ngày commit do máy sinh viên ghi nên sửa được."""
    if repo not in cache:
        try: cache[repo] = [e for e in api(f"/repos/{repo}/events?per_page=100", tok) or [] if e["type"] == "PushEvent"]
        except urllib.error.HTTPError: cache[repo] = []
    best = None
    for e in cache[repo]:
        head, before = e["payload"].get("head"), e["payload"].get("before")
        if not head: continue
        if git(["merge-base", "--is-ancestor", sha, head], cwd=d).returncode == 0 and (
           not before or set(before) == {"0"} or git(["merge-base", "--is-ancestor", sha, before], cwd=d).returncode != 0):
            t = e["created_at"]; best = t if best is None or t < best else best
    return best

def tre_han(c, buoi, ci, push):
    han = c.get("han_nop", {}).get(f"buoi{buoi}", "")
    if not han or not ci: return ""
    h = dt.datetime.fromisoformat(han)
    t = dt.datetime.fromisoformat((push or ci["thoi_gian"]).replace("Z", "+00:00"))
    if t <= h: return "đúng hạn"
    return f"TRỄ {round((t - h).total_seconds() / 3600, 1)} giờ"

# ----------------------------------------------------------------------------- Buổi 0
def cham_buoi0(c, sv):
    d = sv["dir"]; ms = sv["mssv_repo"]
    f = d / "src/lab00/thong-tin.txt"; kq = {}
    kq["repo_truy_cap"] = (sv["collab"], "GV là collaborator" if sv["collab"] else "GV chưa là collaborator (chỉ đọc được vì repo Public) — mời lại GV")
    kq["repo_rieng_tu"] = (bool(sv["private"]), "Private" if sv["private"] else "repo đang Public — yêu cầu chuyển Private")
    kq["ten_repo_dung"] = (bool(re.fullmatch(r"ct482[-_]+" + re.escape(ms.lower()), sv["repo"].split("/")[1].lower())) if ms else False,
                           f"tên repo {sv['repo'].split('/')[1]} (mẫu ct482-<MSSV>)" if ms else "không tìm thấy MSSV trong tên repo")
    khac = sorted(p.name for p in (d / "src/lab00").glob("*")) if (d / "src/lab00").is_dir() else []
    kq["tep_thong_tin"] = (f.is_file(), "có src/lab00/thong-tin.txt" if f.is_file() else
                           (f"sai tên tệp: {', '.join(khac)}" if khac else "chưa push src/lab00"))
    noi = ""
    for p in [f] + [(d / "src/lab00" / k) for k in khac]:
        if p.is_file(): noi = p.read_text(errors="replace").strip(); break
    ms_tep = MSSV_RE.findall(noi.upper())
    ok = bool(noi) and "<" not in noi and ms and ms in ms_tep
    ly_do = ("ghi đúng MSSV" if ok else "còn chỗ trống <...> chưa thay" if "<" in noi else
             f"MSSV trong tệp ({', '.join(ms_tep) or 'không có'}) khác tên repo ({ms or '?'})" if noi else "tệp rỗng/không có")
    kq["noi_dung_dung"] = (ok, ly_do)
    sv["ho_ten"] = re.split(r"\s[-–—]\s|MSSV|MSCB", re.sub(r"(?i)^h[oọ]\s*t[eê]n\s*:?", "", noi.splitlines()[0] if noi else ""))[0].strip(" <>:-")
    return kq, "src/lab00"

# ----------------------------------------------------------------------------- Buổi 1
def cham_buoi1(c, sv):
    d = sv["dir"] / "src/lab01"; tep = sorted(str(p.relative_to(d)) for p in d.rglob("*") if p.is_file()) if d.is_dir() else []
    kq = {"da_push_lab01": (bool(tep), f"{len(tep)} tệp" if tep else "chưa push src/lab01")}
    mr = [t for t in tep if re.search(r"datanode3|\.sh$|\.csv$|\.py$|\.png$", t)]
    sv["mo_rong"] = ", ".join(mr[:8]) + (" ..." if len(mr) > 8 else "")
    return kq, "src/lab01"

# ----------------------------------------------------------------------------- Buổi 2
CHUAN2 = {"wordcount/WordCount.java", "streaming/mapper_revenue.py", "streaming/reducer_revenue.py",
          "streaming/mapper_join.py", "streaming/reducer_join.py"}

def dap_an(c):
    ref = c["thu_muc_ket_qua"] / "_dap-an"
    if (ref / "ok").exists(): return json.loads((ref / "ok").read_text())
    ref.mkdir(parents=True, exist_ok=True); dl = c["du_lieu"]
    if not (dl / "retail_transactions.csv").exists():
        print("Sinh dữ liệu 5 triệu dòng (seed 42)..."); dl.mkdir(parents=True, exist_ok=True)
        subprocess.run([sys.executable, str(c["gen_data"]), "--rows", "5000000", "--out", str(dl)], check=True)
    sample = ref / "sample.txt"; rev, wc, prod = {}, {}, {}
    with open(dl / "retail_transactions.csv") as f, open(sample, "w") as out:
        next(f)
        for line in f:
            p = line.rstrip("\n").split(",")
            rev[p[3]] = rev.get(p[3], 0.0) + int(p[4]) * float(p[5]) * (1 - float(p[6]))
            out.write(f"{p[3]} {p[8]}\n")
            for w in (p[3], p[8]): wc[w] = wc.get(w, 0) + 1
    with open(dl / "products.csv") as f:
        next(f); prod = {l.split(",")[0] for l in f if l.strip()}
    da = {"wc": wc, "rev": {k: round(v, 2) for k, v in rev.items()}, "tong_dt": round(sum(rev.values()), 2),
          "so_gd": sum(wc[k] for k in wc if k[0].islower()), "so_sp": len(prod)}
    (ref / "ok").write_text(json.dumps(da, ensure_ascii=False)); return da

def doc_kv(p):
    out = {}
    if p.exists():
        for l in p.read_text(errors="replace").splitlines():
            if "\t" in l: k, v = l.split("\t", 1); out[k.strip()] = v.strip()
    return out

def chay_sandbox(c, sv, out):
    if out.exists(): shutil.rmtree(out)
    out.mkdir(parents=True); os.chmod(out, 0o777)
    ref = c["thu_muc_ket_qua"] / "_dap-an"
    cmd = ["docker", "run", "--rm", "--network", "none", "--hostname", "cham", "--add-host", "cham:127.0.0.1",
           "--memory", c["ram_moi_bai"], "--cpus", "2", "--pids-limit", "1024", "--entrypoint", "bash",
           "-v", f"{sv['dir'] / 'src/lab02'}:/sv:ro", "-v", f"{c['du_lieu']}:/data:ro",
           "-v", f"{ref / 'sample.txt'}:/ref/sample.txt:ro", "-v", f"{GOC / 'sandbox'}:/sb:ro", "-v", f"{out}:/out",
           c["image"], "/sb/lab02.sh"]
    try:
        p = subprocess.run(cmd, capture_output=True, text=True, timeout=3600)
        (out / "docker.log").write_text(p.stdout[-5000:] + p.stderr[-5000:])
    except subprocess.TimeoutExpired: (out / "buoc.tsv").open("a").write("toan_bo\t124\t3600\n")

def loi_cuoi(p, n=3):
    if not p.exists(): return ""
    ls = [l.strip() for l in p.read_text(errors="replace").splitlines()
          if re.search(r"error|exception|traceback|lỗi|failed|No such", l, re.I) and "WARN" not in l and " INFO " not in l]
    return " | ".join(ls[-n:])[:300]

def cham_buoi2(c, sv, da):
    d = sv["dir"] / "src/lab02"; kq = {}
    if not d.is_dir():
        for k in c["diem"]["buoi2"]: kq[k] = (False, "chưa push src/lab02")
        return kq, "src/lab02"
    out = c["thu_muc_ket_qua"] / "buoi2-chay" / sv["mssv"]
    chay_sandbox(c, sv, out)
    buoc = {l.split("\t")[0]: (int(l.split("\t")[1]), l.split("\t")[2]) for l in (out / "buoc.tsv").read_text().splitlines()} \
        if (out / "buoc.tsv").exists() else {}
    def rc(b): return buoc.get(b, (None, ""))[0]
    if not buoc:  # container không chạy được: lỗi môi trường chấm, không phải lỗi của sinh viên
        ly = "LỖI MÁY CHẤM (sandbox không chạy): " + (out / "docker.log").read_text(errors="replace").strip()[-200:] if (out / "docker.log").exists() else "LỖI MÁY CHẤM"
        for k in c["diem"]["buoi2"]: kq[k] = (False, ly)
        return kq, "src/lab02"
    thieu = sorted(CHUAN2 - {str(p.relative_to(d)) for p in d.rglob("*") if p.is_file()})
    # WordCount
    ref_wc = {k: str(v) for k, v in da["wc"].items()}
    if "wordcount/WordCount.java" in thieu: kq["wordcount_dung"] = (False, "thiếu WordCount.java")
    elif rc("wc_bien_dich") != 0: kq["wordcount_dung"] = (False, "biên dịch lỗi: " + loi_cuoi(out / "wc_bien_dich.log"))
    else:
        w = doc_kv(out / "wc_chay.txt")
        kq["wordcount_dung"] = (w == ref_wc, f"{len(w)} dòng, khớp đáp án" if w == ref_wc else
                                f"chạy lỗi: {loi_cuoi(out / 'wc_chay.log')}" if rc("wc_chay") else f"{len(w)} dòng, sai số đếm/khoá")
    # Combiner
    if rc("wc_combiner") == 0:
        w2 = doc_kv(out / "wc_combiner.txt"); lg = (out / "wc_combiner.log").read_text(errors="replace")
        ci = [int(x) for x in re.findall(r"Combine input records=(\d+)", lg)]
        sb = [int(x) for x in re.findall(r"Reduce shuffle bytes=(\d+)", (out / "wc_chay.log").read_text(errors="replace"))] if (out / "wc_chay.log").exists() else []
        sb2 = [int(x) for x in re.findall(r"Reduce shuffle bytes=(\d+)", lg)]
        ok = w2 == ref_wc and max(ci or [0]) > 0
        kq["combiner_dung"] = (ok, (f"kết quả không đổi; shuffle {max(sb or [0]):,} → {max(sb2 or [0]):,} byte" if ok else
                                    "kết quả khác khi bật combiner" if w2 != ref_wc else "Combine input records = 0 (combiner không được gắn)"))
    else: kq["combiner_dung"] = (False, "không chạy được" + (": " + loi_cuoi(out / "wc_combiner.log") if (out / "wc_combiner.log").exists() else ""))
    # Partitioner
    if rc("wc_partitioner") == 0:
        p0, p1 = doc_kv(out / "wc_p0.txt"), doc_kv(out / "wc_p1.txt")
        ok = {**p0, **p1} == ref_wc and all(k[:1].isupper() for k in p0) and all(k[:1].islower() for k in p1) and p0 and p1
        kq["partitioner_dung"] = (bool(ok), "reducer 0: khu vực, reducer 1: danh mục" if ok else
                                  f"phân vùng sai (reducer 0: {', '.join(list(p0)[:4])}...)")
    else: kq["partitioner_dung"] = (False, "không chạy được" + (": " + loi_cuoi(out / "wc_partitioner.log") if (out / "wc_partitioner.log").exists() else ""))
    # Doanh thu
    if rc("doanh_thu") is None: kq["doanh_thu_dung"] = (False, "thiếu mapper_revenue.py/reducer_revenue.py")
    else:
        r = doc_kv(out / "doanh_thu.txt"); sai = []
        for k, v in da["rev"].items():
            try: x = float(r.get(k, "nan"))
            except ValueError: x = float("nan")
            if not abs(x - v) <= max(0.01, abs(v) * 1e-9): sai.append(k)
        ok = rc("doanh_thu") == 0 and not sai and len(r) == len(da["rev"])
        kq["doanh_thu_dung"] = (ok, "7/7 danh mục khớp" if ok else f"chạy lỗi: {loi_cuoi(out / 'doanh_thu.log')}" if rc("doanh_thu")
                                else f"{len(r)} dòng; sai: {', '.join(sai[:4]) or 'thừa khoá'}")
    # Join
    if rc("join") is None: kq["join_dung"] = (False, "thiếu mapper_join.py/reducer_join.py")
    else:
        rows = [l.split("\t") for l in (out / "join.txt").read_text(errors="replace").splitlines() if l.strip()] if (out / "join.txt").exists() else []
        try: n = sum(int(r[4]) for r in rows); s = sum(float(r[5]) for r in rows); dang = True
        except (IndexError, ValueError): n = s = 0; dang = False
        kr = sum("KHONG_RO" in "\t".join(r) for r in rows)
        ok = rc("join") == 0 and dang and len(rows) == da["so_sp"] and kr == 0 and n == da["so_gd"] and abs(s - da["tong_dt"]) <= max(1, da["tong_dt"] * 1e-9)
        kq["join_dung"] = (ok, f"{len(rows)} dòng, KHONG_RO=0, tổng khớp" if ok else f"chạy lỗi: {loi_cuoi(out / 'join.log')}" if rc("join")
                           else f"{len(rows)} dòng, KHONG_RO={kr}, tổng GD={n:,}" + ("" if dang else ", sai định dạng cột"))
    them = sorted(str(p.relative_to(d)) for p in d.rglob("*") if p.is_file() and p.suffix not in (".class", ".jar")
                  and str(p.relative_to(d)) not in CHUAN2)
    sv["mo_rong"] = ", ".join(them[:8])
    sv["thieu"] = ", ".join(thieu)
    sv["thoi_gian_chay"] = sum(int(v[1] or 0) for v in buoc.values())
    return kq, "src/lab02"

# ----------------------------------------------------------------------------- xuất kết quả
TEN_MUC = {"repo_truy_cap": "Repo truy cập được", "repo_rieng_tu": "Repo Private", "ten_repo_dung": "Tên repo ct482-<MSSV>",
           "tep_thong_tin": "Có thong-tin.txt", "noi_dung_dung": "Nội dung đúng MSSV", "da_push_lab01": "Đã push src/lab01",
           "wordcount_dung": "WordCount 14 dòng", "combiner_dung": "Combiner", "partitioner_dung": "Partitioner",
           "doanh_thu_dung": "Doanh thu 7 danh mục", "join_dung": "Join 500 dòng"}

def ghi_bang(rows, cot, path):
    with open(path.with_suffix(".csv"), "w", encoding="utf-8-sig", newline="") as f:
        w = csv.DictWriter(f, fieldnames=cot); w.writeheader(); w.writerows(rows)
    try:
        from openpyxl import Workbook
        from openpyxl.styles import Font, PatternFill, Alignment
        from openpyxl.utils import get_column_letter
    except ImportError:
        print("  (chưa có openpyxl — chỉ xuất CSV; cài: pip install openpyxl)"); return
    wb = Workbook(); ws = wb.active; ws.title = path.stem[:31]; ws.append(cot)
    for r in rows: ws.append([r.get(k, "") for k in cot])
    for cell in ws[1]:
        cell.font = Font(name="Times New Roman", size=11, bold=True, color="FFFFFF")
        cell.fill = PatternFill("solid", fgColor="1F4E79"); cell.alignment = Alignment(wrap_text=True, vertical="center")
    do, xanh = PatternFill("solid", fgColor="F8CBAD"), PatternFill("solid", fgColor="C6EFCE")
    for row in ws.iter_rows(min_row=2):
        for cell in row:
            cell.font = Font(name="Times New Roman", size=11)
            if cell.value == "✗" or (isinstance(cell.value, str) and cell.value.startswith("TRỄ")): cell.fill = do
            elif cell.value == "✓": cell.fill = xanh
    for i, k in enumerate(cot, 1):
        w = max([len(str(k))] + [len(str(r.get(k, ""))) for r in rows])
        ws.column_dimensions[get_column_letter(i)].width = min(max(6, w + 2), 60)
    ws.freeze_panes = "D2"; ws.auto_filter.ref = ws.dimensions
    wb.save(path.with_suffix(".xlsx"))

def cham(c, ds_buoi, co_gio_push):
    ds = json.loads((c["thu_muc_bai"] / "danh-sach.json").read_text())
    tok = token() if co_gio_push else None
    kqdir = c["thu_muc_ket_qua"]; kqdir.mkdir(parents=True, exist_ok=True)
    svs = []
    for x in ds:
        if not x["ok"] or x["repo"] in c["bo_qua"]: continue
        ms = mssv_tu_ten(x["repo"].split("/")[1])
        svs.append({"repo": x["repo"], "private": x["private"], "collab": x.get("collab", True), "dir": c["thu_muc_bai"] / ten_thu_muc(x["repo"]),
                    "mssv_repo": ms, "mssv": ms or x["repo"].split("/")[1], "ho_ten": ""})
    for sv in svs: cham_buoi0(c, sv)  # lấy họ tên từ thong-tin.txt cho mọi buổi
    dem = {}
    for sv in svs: dem.setdefault(sv["mssv"], []).append(sv["repo"])
    for sv in svs:
        sv["trung"] = ", ".join(r for r in dem[sv["mssv"]] if r != sv["repo"])
    da = dap_an(c) if 2 in ds_buoi else None
    for b in ds_buoi:
        hamcham = {0: cham_buoi0, 1: cham_buoi1, 2: lambda c_, s_: cham_buoi2(c_, s_, da)}[b]
        print(f"Chấm Buổi {b}: {len(svs)} repo ...")
        for sv in svs:  # xoá giá trị của buổi trước (bài chưa nộp không ghi lại các khoá này)
            for k in ("mo_rong", "thieu", "thoi_gian_chay"): sv.pop(k, None)
        with cf.ThreadPoolExecutor(c["so_luong_song_song"] if b == 2 else 8) as ex:
            res = list(ex.map(lambda s: (s, *hamcham(c, s)), svs))
        trong_so = c["diem"][f"buoi{b}"]; rows = []
        phdir = kqdir / f"phan-hoi-buoi{b}"; phdir.mkdir(exist_ok=True)
        for sv, kq, thu_muc in sorted(res, key=lambda t: t[0]["mssv"]):
            ci = commit_cuoi(sv["dir"], thu_muc)
            push = gio_push(sv["repo"], sv["dir"], ci["sha"], tok) if (tok and ci) else ""
            diem = round(sum(trong_so.get(k, 0) for k, (ok, _) in kq.items() if ok), 2)
            r = {"MSSV": sv["mssv"], "Họ tên": sv["ho_ten"], "Repo": sv["repo"]}
            for k, (ok, _) in kq.items(): r[TEN_MUC.get(k, k)] = "✓" if ok else "✗"
            if sum(trong_so.values()) > 0: r[f"Điểm tự động (/{sum(trong_so.values()):g})"] = f"{diem:g}"
            r["Commit cuối"] = dt.datetime.fromisoformat(ci["thoi_gian"]).astimezone(TZ).strftime("%Y-%m-%d %H:%M") if ci else ""
            r["Giờ push (GitHub)"] = (dt.datetime.fromisoformat(push.replace("Z", "+00:00")).astimezone(TZ).strftime("%Y-%m-%d %H:%M") if push else "")
            r["Hạn nộp"] = tre_han(c, b, ci, push) if ci else "chưa nộp"
            r["Số commit"] = ci["so_commit"] if ci else 0
            if b in (1, 2): r["Tệp mở rộng (GV xem)"] = sv.get("mo_rong", "")
            if b == 2: r["Thiếu tệp"] = sv.get("thieu", "")
            r["Ghi chú"] = "; ".join((["TRÙNG MSSV với " + sv["trung"]] if sv.get("trung") else []) +
                                     [f"{TEN_MUC.get(k, k)}: {ly}" for k, (ok, ly) in kq.items() if not ok])
            r["Điểm báo cáo (GV)"] = ""; rows.append(r)
            # phản hồi cho sinh viên
            md = [f"# Kết quả chấm tự động Buổi {b} — {sv['mssv']} {sv['ho_ten']}", "",
                  f"Repo: `{sv['repo']}` · commit `{ci['sha'][:7] if ci else '—'}` ({r['Commit cuối'] or 'chưa nộp'})", "",
                  "| Mục kiểm tra | Kết quả | Chi tiết |", "|---|---|---|"]
            md += [f"| {TEN_MUC.get(k, k)} | {'✓' if ok else '✗'} | {ly.replace('|', '/')} |" for k, (ok, ly) in kq.items()]
            if sum(trong_so.values()) > 0:
                md += ["", f"Điểm phần tự động: **{diem:g} / {sum(trong_so.values()):g}**. Phần còn lại chấm theo báo cáo nộp trên LMS."]
            (phdir / f"{sv['mssv']}.md").write_text("\n".join(md) + "\n", encoding="utf-8")
        ghi_bang(rows, list(rows[0].keys()), kqdir / f"buoi{b}")
        dat = sum(1 for r in rows if all(r.get(TEN_MUC.get(k, k)) == "✓" for k in trong_so))
        print(f"  → {kqdir / f'buoi{b}.csv'} (+.xlsx), {phdir}/  · {dat}/{len(rows)} đạt toàn bộ mục tự động")

def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sp = ap.add_subparsers(dest="lenh", required=True)
    a = sp.add_parser("dong-bo"); a.add_argument("--nhan-loi-moi", action="store_true", help="nhận lời mời collaborator có tên chứa tiền tố")
    b = sp.add_parser("cham"); b.add_argument("--buoi", type=int, nargs="+", required=True, choices=[0, 1, 2])
    b.add_argument("--gio-push", action="store_true", help="lấy giờ push thật từ GitHub (PushEvent, 90 ngày gần nhất)")
    x = ap.parse_args(); c = cau_hinh()
    if x.lenh == "dong-bo": dong_bo(c, x.nhan_loi_moi)
    else: cham(c, x.buoi, x.gio_push)

if __name__ == "__main__":
    main()

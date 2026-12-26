#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
SPOT:ON — 기업정보 수집 파이프라인 (국민연금공단 「국민연금 가입 사업장 내역」, data.go.kr 3046071)
------------------------------------------------------------------------------------------------
· Cloudflare Worker IP 대역에서 data.go.kr 이 HTTP 503(SERVICETIMEOUT_ERROR 05)을 반환하므로
  GitHub Actions(일반 서버 IP)에서 실행해 정적 JSON 스냅샷을 만들고 GitHub Pages 로 서빙한다.
· API 키는 환경변수 DATA_GO_KR_API_KEY 에서만 읽는다. 값은 출력·파일·로그 어디에도 남기지 않는다.
· 표준 라이브러리만 사용 (Python 3.9+).

사용:
  DATA_GO_KR_API_KEY=... python3 scripts/fetch_companies.py [옵션]

옵션:
  --budget=N            이번 실행에서 쓸 최대 API 호출 수 (기본 5500, 0=무제한)
  --force               저장된 기준월과 같아도 강제로 다시 수집
  --only=CODE[,CODE]    지정한 10자리 법정동코드만 수집 (나머지 동 데이터는 유지)
  --no-probe            최신월 확인(동당 1콜)을 건너뛰고 저장된 상태만 사용
  --geocode-only        API 수집 없이 좌표 지오코딩만 진행 (JSON 재작성)
  --geocode-max=N       이번 실행에서 새로 지오코딩할 도로명주소 최대 개수 (기본 500, 0=안 함)
  --no-geocode          지오코딩(OpenStreetMap Nominatim) 생략, 캐시된 좌표만 사용
  --include-construction  건설 일용·공사 행(이름에 '일용'·'(상용)' 포함)도 상세조회 대상에 포함
  --min-staff=N         저장 최소 가입자수 (기본 companies-areas.json 의 minStaff=10)

출력:
  market-map/data/companies-sample.json   — SPOT:ON 지도용 경량 스냅샷 (전 권역 1파일)
  market-map/data/company-geocodes.json   — 도로명주소 → 좌표 캐시 (Nominatim 결과, 재조회 방지)

갱신 전략 (개발계정 10,000콜/일 보호):
  1) 동마다 목록 1페이지 1행만 받아 최신 기준월(dataCrtYm)을 확인(동당 1콜).
  2) 저장된 기준월과 같으면 그 동은 건너뛴다 → 평소 주간 실행은 확인 콜만 소비.
  3) 새 기준월이 나오면 오래된 동부터 예산(budget) 안에서 동별로 상세(직원수·업종)를 조회한다.
     예산이 부족해 남은 동은 다음 실행에서 이어서 처리된다.
  4) 동별 detailCap 을 넘는 큰 동은 개인사업장(10명 이상 확정) → 법인형 상호 법인 순으로 상세를 샘플링한다(complete=false·sampled=true 표시).
  5) 가입자수(jnngpCnt) ≥ minStaff(10) 인 사업장만 저장한다.
"""
import argparse
import json
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
AREAS_PATH = HERE / "companies-areas.json"
OUT_PATH = ROOT / "market-map" / "data" / "companies-sample.json"
GEO_PATH = ROOT / "market-map" / "data" / "company-geocodes.json"

NPS_BASE = "https://apis.data.go.kr/B552015/NpsBplcInfoInqireServiceV2"
SOURCE_NAME = "국민연금공단_국민연금 가입 사업장 내역 (3046071)"
SOURCE_URL = "https://www.data.go.kr/data/3046071/openapi.do"
NOMINATIM_URL = "https://nominatim.openstreetmap.org/search"
NOMINATIM_UA = "spoton-company-pipeline/1.0 (+https://github.com/yg6072-max/hub)"
UA = "spoton-company-pipeline/1.0"
DETAIL_WORKERS = 3
DETAIL_GAP = 0.11
NOMINATIM_GAP = 1.1


def now_iso():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.000Z")


def clean(v):
    return re.sub(r"\s+", " ", str(v if v is not None else "")).strip()


def to_int(v, default=0):
    s = re.sub(r"[^0-9-]", "", str(v if v is not None else ""))
    try:
        return int(s) if s not in ("", "-") else default
    except ValueError:
        return default


def round6(n):
    return round(float(n) * 1e6) / 1e6


class BudgetExceeded(Exception):
    pass


# ------------------------------------------------------------------ key handling
def decode_service_key(raw):
    """data.go.kr 'Encoding' 키(%2B·%2F 등)는 한 번 풀어 URLSearchParams/quote 가 한 번만 인코딩하게 맞춘다."""
    k = str(raw or "").strip()
    if not k:
        return ""
    if "%" in k:
        try:
            k = urllib.parse.unquote(k)
        except Exception:
            pass
    return k


# ------------------------------------------------------------------ io helpers
def read_json(path, fallback):
    try:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return fallback


def write_json_atomic(path, obj):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp-" + str(os.getpid()))
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, separators=(",", ":"))
    os.replace(tmp, path)


# ------------------------------------------------------------------ NPS client
def items_array(items_node):
    if not isinstance(items_node, dict):
        return []
    it = items_node.get("item")
    if it is None:
        return []
    if isinstance(it, list):
        return [x for x in it if isinstance(x, dict)]
    if isinstance(it, dict):
        return [it]
    return []


class NpsClient:
    def __init__(self, key, budget):
        self.key = key
        self.budget = budget if budget and budget > 0 else 10 ** 9
        self.calls = 0
        self.last_error = ""

    def remaining(self):
        return max(0, self.budget - self.calls)

    def call(self, op, params):
        """3046071 오퍼레이션 1콜. URL(키 포함)은 어떤 오류 메시지에도 넣지 않는다."""
        if self.calls >= self.budget:
            raise BudgetExceeded()
        self.calls += 1
        q = {"serviceKey": self.key, "dataType": "json"}
        for k, v in params.items():
            q[k] = str(v)
        url = NPS_BASE + "/" + op + "?" + urllib.parse.urlencode(q, safe="")
        last = "network_error"
        for attempt in range(3):
            try:
                req = urllib.request.Request(url, headers={"Accept": "application/json", "User-Agent": UA})
                with urllib.request.urlopen(req, timeout=45) as r:
                    text = r.read().decode("utf-8", "replace")
                    status = r.status
            except urllib.error.HTTPError as e:
                try:
                    text = e.read().decode("utf-8", "replace")
                except Exception:
                    text = ""
                status = e.code
            except Exception as e:  # URLError, timeout ...
                last = "timeout" if "timed out" in str(e).lower() else "network_" + type(e).__name__
                time.sleep(1.2 * (attempt + 1))
                continue
            data = None
            try:
                data = json.loads(text)
            except Exception:
                data = None
            if not isinstance(data, dict):
                last = "http_" + str(status)
                if status >= 500 or status == 429:
                    time.sleep(1.5 * (attempt + 1))
                    continue
                self.last_error = last
                return {"ok": False, "error": last}
            if "OpenAPI_ServiceResponse" in data:
                h = (data.get("OpenAPI_ServiceResponse") or {}).get("cmmMsgHeader") or {}
                rc = clean(h.get("returnReasonCode"))
                last = "gateway_" + (rc or "error")
                self.last_error = last
                # 22 트래픽초과 · 30 미등록 · 20/21 서비스 상태 오류는 재시도 무의미
                if rc and rc not in ("22", "30", "20", "21"):
                    time.sleep(1.5 * (attempt + 1))
                    continue
                return {"ok": False, "error": last, "resultCode": rc,
                        "resultMsg": clean(h.get("returnAuthMsg") or h.get("errMsg"))[:120]}
            resp = data.get("response") or {}
            header = resp.get("header") or {}
            code = clean(header.get("resultCode"))
            body = resp.get("body") or {}
            if code == "00":
                return {"ok": True, "totalCount": to_int(body.get("totalCount"), 0),
                        "items": items_array(body.get("items"))}
            if code == "03":  # NODATA
                return {"ok": True, "totalCount": 0, "items": [], "nodata": True}
            last = "result_" + (code or "unknown")
            self.last_error = last + (" " + clean(header.get("resultMsg"))[:80] if header.get("resultMsg") else "")
            if code in ("99", ""):
                time.sleep(1.2 * (attempt + 1))
                continue
            return {"ok": False, "error": last, "resultCode": code, "resultMsg": clean(header.get("resultMsg"))[:120]}
        self.last_error = last
        return {"ok": False, "error": last}


def is_quota_error(err):
    s = str(err or "")
    return s in ("gateway_22", "result_22") or "quota" in s.lower() or "limit" in s.lower()


# ------------------------------------------------------------------ area config
def flatten_areas(cfg):
    out = []
    for region in cfg.get("regions") or []:
        for sg in region.get("sigungus") or []:
            for d in sg.get("dongs") or []:
                cap = d.get("detailCap")
                out.append({
                    "code": d["code"], "name": d["name"],
                    "detailCap": (to_int(cap, 0) or None) if cap is not None else None,
                    "note": d.get("note", ""),
                    "region": region.get("id", ""), "sido": region.get("sido", ""),
                    "sgguCode": sg.get("sgguCode", ""),
                    "sigungu": sg.get("name", "") if sg.get("name", "") != region.get("sido", "") else "",
                })
    return out


# ------------------------------------------------------------------ tagging / ranking
RE_CORP = re.compile(r"(주식회사|\(주\)|㈜|유한회사|\(유\)|재단|사단|법인|공사|공단|협회|조합|은행|보험|증권|저축은행|캐피탈|병원|의료원|대학교|대학|연구원|연구소|학교법인|의료법인|사회복지법인|호텔|리조트|백화점|아울렛)")
RE_CONSTRUCTION = re.compile(r"(일용|\(상용\))")   # 건설 일용·공사 협력업체 (상주 인력 아님)
RE_APT = re.compile(r"(아파트|주상복합|오피스텔).{0,12}(관리|관리사무소)|관리사무소")
RE_SCHOOL = re.compile(r"(초등학교|중학교|고등학교|특수학교|대학교|대학원|외국인학교|국제학교|각종학교|학교법인)")
RE_CHILDCARE = re.compile(r"(어린이집|유치원|보육|키즈|KIDZ)", re.I)
RE_WELFARE = re.compile(r"(요양|복지|장애인|노인|병원|의료원|보건소|케어|재활|호스피스|돌봄|아동|청소년|상담)")
RE_PUBLIC = re.compile(r"(공사|공단|연구원|연구소|시청|구청|경찰서|소방서|우체국|세무서|교육청|법원|검찰|지방자치|행정복지센터|주민센터|선거관리위원회|국립|대학교)")
RE_FINANCE = re.compile(r"(은행|증권|보험|저축은행|캐피탈|카드|자산운용|투자)")


def tag_of(name, industry):
    n = str(name or "")
    ind = str(industry or "")
    if RE_CONSTRUCTION.search(n):
        return "construction"
    if RE_APT.search(n):
        return "apt"
    if RE_CHILDCARE.search(n):
        return "childcare"
    if RE_SCHOOL.search(n):
        return "school"
    if RE_WELFARE.search(n) or re.search(r"(보건업|의료|요양|복지)", ind):
        return "welfare"
    if RE_FINANCE.search(n) or re.search(r"(금융|보험|은행)", ind):
        return "finance"
    if RE_PUBLIC.search(n) or re.search(r"공공행정", ind):
        return "public"
    return "biz"


def rank_for_detail(rows):
    """detailCap 이 걸린 동에서 상세조회 우선순위.

    3046071 원장 자체가 '3인 이상 법인 + 10인 이상 개인사업장' 기준이므로
    · 개인사업장(wkplStylDvcd=2)은 사실상 가입자수 10명 이상 확정 → 최우선(실측 죽동 12/12)
    · 법인(style 1)은 3인 이상 소법인이 많아 10명 이상 비율이 낮음(서울 큰 동 법인형 중 ~10~15%) →
      그나마 규모가 있을 법인형 상호(주식회사·㈜·재단·병원·연구원 등)를 개인사업장 다음 순위로.
    동점이면 API 원래 순서(기준월 내 seq 내림차순) 유지."""
    order = []
    for i, r in enumerate(rows):
        if r["styleCode"] == "2":
            score = 0
        elif RE_CORP.search(r["name"]):
            score = 1
        else:
            score = 2
        order.append((score, i, r))
    order.sort(key=lambda x: (x[0], x[1]))
    return [x[2] for x in order]


# ------------------------------------------------------------------ fetching
def probe_dong(client, d):
    r = client.call("getBassInfoSearchV2", {
        "ldongAddrMgplDgCd": d["code"][0:2], "ldongAddrMgplSgguCd": d["code"][2:5], "ldongAddrMgplSgguEmdCd": d["code"][5:8],
        "pageNo": 1, "numOfRows": 1,
    })
    if not r.get("ok"):
        return {"ok": False, "error": r.get("error", ""), "resultCode": r.get("resultCode", ""), "resultMsg": r.get("resultMsg", "")}
    it = r["items"][0] if r["items"] else None
    return {"ok": True, "ym": clean(it.get("dataCrtYm")) if it else "", "total12": r.get("totalCount", 0)}


def fetch_dong(client, d, cfg, include_construction, log):
    dg, sggu, emd = d["code"][0:2], d["code"][2:5], d["code"][5:8]
    max_pages = to_int(cfg.get("maxListPages"), 80) or 80
    rows, seen = [], set()
    ym, total12, list_pages, list_complete, api_error = "", 0, 0, True, ""
    stop = False
    for page in range(1, max_pages + 1):
        if stop:
            break
        try:
            r = client.call("getBassInfoSearchV2", {
                "ldongAddrMgplDgCd": dg, "ldongAddrMgplSgguCd": sggu, "ldongAddrMgplSgguEmdCd": emd,
                "pageNo": page, "numOfRows": 100,
            })
        except BudgetExceeded:
            list_complete = False
            api_error = "budget"
            break
        if not r.get("ok"):
            list_complete = False
            api_error = r.get("error", "error")
            break
        list_pages += 1
        items = r.get("items") or []
        if page == 1:
            total12 = r.get("totalCount", 0)
            ym = clean(items[0].get("dataCrtYm")) if items else ""
        if not items:
            break
        for it in items:
            y = clean(it.get("dataCrtYm"))
            if y < ym:
                stop = True
                break
            seq = to_int(it.get("seq"), 0)
            if not seq or seq in seen:
                continue
            seen.add(seq)
            rows.append({
                "seq": seq, "name": clean(it.get("wkplNm")), "styleCode": clean(it.get("wkplStylDvcd")),
                "status": clean(it.get("wkplJnngStcd")), "addr": clean(it.get("wkplRoadNmDtlAddr")),
                "bizNo": clean(it.get("bzowrRgstNo")),
            })
        if len(rows) >= total12:
            break
        if page >= max_pages:
            list_complete = False
        time.sleep(0.11)

    active_all = [r for r in rows if r["status"] == "1"]
    if include_construction:
        excluded = []
        active = active_all
    else:
        excluded = [r for r in active_all if RE_CONSTRUCTION.search(r["name"])]
        active = [r for r in active_all if not RE_CONSTRUCTION.search(r["name"])]

    cap = max(1, d["detailCap"] or to_int(cfg.get("defaultDetailCap"), 400) or 400)
    scan = rank_for_detail(active)[:cap]

    # 상세(직원수·업종) 조회 — 동시 3
    details = []
    stop_reason = ""
    lock = __import__("threading").Lock()
    cursor = {"i": 0}

    def worker():
        nonlocal stop_reason, api_error
        from concurrent.futures import ThreadPoolExecutor  # noqa: F401
        while True:
            if stop_reason:
                return
            with lock:
                my = cursor["i"]
                cursor["i"] += 1
            if my >= len(scan):
                return
            row = scan[my]
            try:
                r = client.call("getDetailInfoSearchV2", {"seq": row["seq"]})
            except BudgetExceeded:
                stop_reason = stop_reason or "budget"
                return
            if r.get("ok") and r.get("items"):
                with lock:
                    details.append({"row": row, "detail": r["items"][0]})
            elif not r.get("ok"):
                if is_quota_error(r.get("error")):
                    stop_reason = stop_reason or "quota"
                    api_error = api_error or r.get("error", "")
                    return
                api_error = api_error or r.get("error", "")
            time.sleep(DETAIL_GAP)

    from concurrent.futures import ThreadPoolExecutor
    n_workers = min(DETAIL_WORKERS, max(1, len(scan)))
    if scan:
        with ThreadPoolExecutor(max_workers=n_workers) as ex:
            list(ex.map(lambda _: worker(), range(n_workers)))

    sampled = cap < len(active)
    complete = list_complete and not stop_reason and len(scan) == len(active)
    # partialFetch = 예산/트래픽 한도로 중간에 끊긴 동 → 다음 실행에서 다시 받아야 함.
    # (detailCap 으로 일부만 샘플링한 동은 '설계상 부분'이라 재수집 대상이 아니다.)
    partial_fetch = (not list_complete) or bool(stop_reason) or len(details) < len(scan)
    log("  · %s %s %s: %s 목록 %d페이지/%d활성 → 상세 %d/%d%s%s" % (
        d["sido"], d["sigungu"], d["name"], ym or "-", list_pages, len(active_all), len(details), len(scan),
        (" (cap %d)" % cap) if sampled else "",
        "" if not partial_fetch else (" [중단%s]" % (":" + stop_reason if stop_reason else ""))))

    return {
        "ym": ym, "activeCount": len(active_all), "excludedConstruction": len(excluded),
        "listPages": list_pages, "listComplete": list_complete, "detailCap": cap,
        "detailScanned": len(details), "complete": complete, "sampled": sampled,
        "partialFetch": partial_fetch, "apiError": api_error, "details": details,
    }


# ------------------------------------------------------------------ Nominatim geocoding
def nominatim_lookup(addr):
    qs = urllib.parse.urlencode({"q": addr, "format": "json", "limit": "1", "countrycodes": "kr", "accept-language": "ko"})
    req = urllib.request.Request(NOMINATIM_URL + "?" + qs, headers={"User-Agent": NOMINATIM_UA, "Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=30) as r:
        arr = json.loads(r.read().decode("utf-8", "replace"))
    if isinstance(arr, list) and arr:
        lat, lng = float(arr[0].get("lat")), float(arr[0].get("lon"))
        return [round6(lat), round6(lng)]
    return None


def geocode_missing(items, geo_cache, max_new, log):
    results = geo_cache.setdefault("results", {})
    addrs, seen = [], set()
    for it in items:
        a = clean(it.get("addr"))
        if not a or a in seen:
            continue
        seen.add(a)
        if a in results:
            continue
        addrs.append(a)
    looked = found = errors = err_streak = 0
    limit = min(len(addrs), max(0, max_new))
    for i in range(limit):
        a = addrs[i]
        try:
            pt = nominatim_lookup(a)
            results[a] = pt  # None = OSM 에서 찾지 못함 → 캐시에 남겨 재조회 방지
            looked += 1
            if pt:
                found += 1
            err_streak = 0
        except Exception:
            errors += 1
            err_streak += 1
            if err_streak >= 5:
                log("  · Nominatim 연속 오류 5회 — 이번 실행 지오코딩 중단")
                break
        if looked and looked % 25 == 0:
            log("  · 지오코딩 %d/%d …" % (looked, limit))
            try:  # 중단(타임아웃)돼도 그때까지의 결과는 남기도록 25건마다 캐시 저장
                write_json_atomic(GEO_PATH, geo_cache)
            except Exception:
                pass
        time.sleep(NOMINATIM_GAP)  # Nominatim 정책: 초당 1회 이하

    for it in items:
        a = clean(it.get("addr"))
        pt = results.get(a) if a else None
        if isinstance(pt, list) and len(pt) == 2:
            it["lat"], it["lng"], it["locationPrecision"] = pt[0], pt[1], "road"
        else:
            it["lat"], it["lng"], it["locationPrecision"] = 0, 0, "none"
    unresolved = sum(1 for v in results.values() if not (isinstance(v, list) and len(v) == 2))
    return {"looked": looked, "found": found, "errors": errors, "cached": len(results),
            "unresolved": unresolved, "pending": max(0, len(addrs) - looked)}


# ------------------------------------------------------------------ output
def build_output(items, dongs, min_staff, region_id=None):
    months = sorted([d.get("month") for d in dongs if d.get("month")])
    regions = []
    for d in dongs:
        r = d.get("region", "")
        if r and r not in regions:
            regions.append(r)
    out = {
        "ok": True,
        "source": SOURCE_NAME,
        "sourceUrl": SOURCE_URL,
        "generatedAt": now_iso(),
        "month": months[-1] if months else "",
        "minStaff": min_staff,
        "counts": {
            "dongs": len(dongs),
            "dongsComplete": sum(1 for d in dongs if d.get("complete")),
            "dongsSampled": sum(1 for d in dongs if d.get("sampled")),
            "workplaces": len(items),
            "staffTotal": sum(to_int(it.get("staff")) for it in items),
            "withCoords": sum(1 for it in items if it.get("lat") and it.get("lng")),
        },
        "detailCovered": len(items),
        "detailPending": 0,
        "regions": regions,
        "dongs": dongs,
        "items": items,
    }
    if region_id:
        out["region"] = region_id
    return out


def write_output(items, dongs, min_staff, log, prev=None):
    out = build_output(items, dongs, min_staff)
    # 데이터(items·dongs)가 이전 파일과 같으면 다시 쓰지 않는다 (주간 확인 콜만 돈 날 불필요한 커밋 방지)
    if prev and isinstance(prev.get("items"), list) and isinstance(prev.get("dongs"), list):
        try:
            same = (json.dumps(prev.get("items"), ensure_ascii=False, separators=(",", ":")) == json.dumps(out["items"], ensure_ascii=False, separators=(",", ":"))
                   and json.dumps(prev.get("dongs"), ensure_ascii=False, separators=(",", ":")) == json.dumps(out["dongs"], ensure_ascii=False, separators=(",", ":")))
            if same:
                log("[out] 변경 없음 — %s 유지 (기준월 %s, 사업장 %d곳)" % (OUT_PATH.relative_to(ROOT), out["month"] or "-", out["counts"]["workplaces"]))
                return prev
        except Exception:
            pass
    # 권역별 분할 파일 (선택 로드용): market-map/data/companies/companies-{region}.json
    region_ids = []
    for d in dongs:
        if d.get("region") and d["region"] not in region_ids:
            region_ids.append(d["region"])
    region_files = {}
    if len(region_ids) > 1:
        for rid in region_ids:
            r_dongs = [d for d in dongs if d.get("region") == rid]
            r_codes = {d["code"] for d in r_dongs}
            r_items = [it for it in items if it.get("dong") in r_codes]
            r_out = build_output(r_items, r_dongs, min_staff, region_id=rid)
            r_path = ROOT / "market-map" / "data" / "companies" / ("companies-%s.json" % rid)
            write_json_atomic(r_path, r_out)
            region_files[rid] = "companies/companies-%s.json" % rid
    out["regionFiles"] = region_files
    write_json_atomic(OUT_PATH, out)
    kb = round(OUT_PATH.stat().st_size / 1024, 1)
    log("[out] %s · %sKB · 사업장 %d곳(직원 합계 %d명) · 동 %d개(완전 %d · 샘플 %d) · 기준월 %s · 좌표 %d/%d" % (
        OUT_PATH.relative_to(ROOT), kb, out["counts"]["workplaces"], out["counts"]["staffTotal"],
        out["counts"]["dongs"], out["counts"]["dongsComplete"], out["counts"]["dongsSampled"], out["month"] or "-",
        out["counts"]["withCoords"], out["counts"]["workplaces"]))
    if region_files:
        log("[out] 권역별 분할: " + ", ".join("%s(%dKB)" % (k, round((ROOT / "market-map" / "data" / v).stat().st_size / 1024, 1)) for k, v in region_files.items()))
    return out


def build_step_summary(items, dongs, calls, budget, fetched, skipped, geo_info, min_staff):
    staff_total = sum(to_int(it.get("staff")) for it in items)
    rows = []
    for d in dongs:
        rows.append("| %s %s %s | %s | %s | %s%s | %s | %s |" % (
            d.get("sido", ""), d.get("sigungu", ""), d.get("name", ""), d.get("month", ""),
            d.get("activeCount", ""), d.get("detailScanned", ""),
            (" (cap %s)" % d.get("detailCap")) if d.get("sampled") else "",
            d.get("kept", 0), "완전" if d.get("complete") else "부분"))
    out = ["# SPOT:ON 기업정보 수집 결과 (국민연금 3046071)", "",
           "- 실행: %s · API 호출 %s / 예산 %s" % (now_iso(), calls, budget),
           "- 갱신한 동 %s개 · 유지 %s개 · 저장 사업장 %s곳 (직원 ≥ %s명 합계 %s명)" % (fetched, skipped, len(items), min_staff, staff_total)]
    if geo_info:
        out.append("- 좌표: 신규 지오코딩 %s건(성공 %s) · 남은 미조회 %s" % (geo_info["looked"], geo_info["found"], geo_info["pending"]))
    out += ["", "| 동 | 기준월 | 활성 사업장 | 상세 조회 | 저장(≥%s명) | 상태 |" % min_staff, "|---|---|---|---|---|---|"] + rows + [""]
    return "\n".join(out)


# ------------------------------------------------------------------ main
def main(argv):
    ap = argparse.ArgumentParser(add_help=True)
    ap.add_argument("--budget", type=int, default=5500)
    ap.add_argument("--force", action="store_true")
    ap.add_argument("--only", default="")
    ap.add_argument("--no-probe", action="store_true")
    ap.add_argument("--geocode-only", action="store_true")
    ap.add_argument("--geocode-max", type=int, default=500)
    ap.add_argument("--no-geocode", action="store_true")
    ap.add_argument("--include-construction", action="store_true")
    ap.add_argument("--min-staff", type=int, default=None)
    args = ap.parse_args(argv)

    cfg = read_json(AREAS_PATH, None)
    if not cfg:
        print("[fatal] companies-areas.json 없음", file=sys.stderr)
        return 1
    min_staff = args.min_staff if args.min_staff is not None else to_int(cfg.get("minStaff"), 10)
    all_dongs = flatten_areas(cfg)
    by_code = {d["code"]: d for d in all_dongs}
    lines = []

    def log(s):
        print(s, flush=True)
        lines.append(s)

    prev = read_json(OUT_PATH, None)
    prev_dongs = {d.get("code"): d for d in ((prev or {}).get("dongs") or []) if d.get("code")}
    prev_items_by_dong = {}
    for it in (prev or {}).get("items") or []:
        prev_items_by_dong.setdefault(it.get("dong") or "", []).append(it)
    geo_cache = read_json(GEO_PATH, None) or {}
    geo_cache.setdefault("version", 1)
    geo_cache["source"] = "OpenStreetMap Nominatim (ODbL)"
    geo_cache.setdefault("results", {})
    geo_cache.setdefault("updatedAt", now_iso())

    only_set = set([c.strip() for c in args.only.split(",") if c.strip()])

    if args.geocode_only:
        log("[mode] geocode-only — API 수집 생략")
        items = (prev or {}).get("items") or []
        dongs = (prev or {}).get("dongs") or []
        geo_info = geocode_missing(items, geo_cache, args.geocode_max, log)
        geo_cache["updatedAt"] = now_iso()
        write_json_atomic(GEO_PATH, geo_cache)
        write_output(items, dongs, min_staff, log, prev)
        log("[geocode] 신규 %d건(성공 %d) · 캐시 %d주소(미해결 %d) · 남은 미조회 %d" % (
            geo_info["looked"], geo_info["found"], geo_info["cached"], geo_info["unresolved"], geo_info["pending"]))
        return 0

    key = decode_service_key(os.environ.get("DATA_GO_KR_API_KEY"))
    if not key:
        print("[fatal] 환경변수 DATA_GO_KR_API_KEY 가 없습니다. "
              "(GitHub: Settings → Secrets and variables → Actions → New repository secret: DATA_GO_KR_API_KEY)", file=sys.stderr)
        return 1

    client = NpsClient(key, args.budget)
    dong_state = dict(prev_dongs)
    items_by_dong = {k: list(v) for k, v in prev_items_by_dong.items()}

    targets = [d for d in all_dongs if not only_set or d["code"] in only_set]
    unknown = [c for c in only_set if c not in by_code]
    if unknown:
        log("[warn] companies-areas.json 에 없는 코드 무시: %s" % ",".join(unknown))

    # 1) 최신 기준월 확인 (동당 1콜)
    probe_count = dongs_skipped = 0
    pending = []
    budget_exhausted = False
    for d in targets:
        if args.no_probe:
            st = dong_state.get(d["code"])
            if args.force or not st or not st.get("month") or st.get("partialFetch") is True:
                pending.append({"d": d})
            else:
                dongs_skipped += 1
            continue
        try:
            p = probe_dong(client, d)
            probe_count += 1
        except BudgetExceeded:
            budget_exhausted = True
            break
        if not p.get("ok"):
            log("[probe] %s (%s) 오류: %s %s" % (d["name"], d["code"], p.get("error"), p.get("resultMsg", "")))
            if is_quota_error(p.get("error")):
                budget_exhausted = True
                break
            continue
        st = dong_state.get(d["code"])
        # 재수집 대상: 강제 · 첫 수집 · 새 기준월 · 지난 실행이 중단(partialFetch)
        # (detailCap 샘플링으로 complete=false 인 동은 같은 달에 다시 받지 않는다)
        needs = (args.force or not st or not st.get("month")
                 or (p.get("ym") and p["ym"] > st.get("month", "")) or st.get("partialFetch") is True)
        if needs:
            pending.append({"d": d, "ym": p.get("ym", "")})
        else:
            dongs_skipped += 1
            st["lastCheckedAt"] = now_iso()
            dong_state[d["code"]] = st
    log("[probe] 확인 %d동 · 갱신대상 %d동 · 최신월 유지 %d동 (누적 호출 %d/%d)" % (
        probe_count, len(pending), dongs_skipped, client.calls, args.budget))

    # 2) 오래된 동부터 예산 범위 안에서 수집
    order_index = {d["code"]: i for i, d in enumerate(all_dongs)}
    pending.sort(key=lambda p: ((dong_state.get(p["d"]["code"]) or {}).get("updatedAt", "") or "", order_index[p["d"]["code"]]))

    dongs_fetched = 0
    for p in pending:
        if client.calls >= client.budget:
            budget_exhausted = True
            break
        d = p["d"]
        try:
            res = fetch_dong(client, d, cfg, args.include_construction, log)
        except BudgetExceeded:
            budget_exhausted = True
            break
        dongs_fetched += 1
        if not res["ym"]:
            continue  # 데이터 없음

        kept, staff_sum = [], 0
        for pair in res["details"]:
            row, detail = pair["row"], pair["detail"]
            staff = to_int(detail.get("jnngpCnt"), 0)
            if staff < min_staff:
                continue
            name = clean(detail.get("wkplNm")) or row["name"]
            industry = clean(detail.get("vldtVlKrnNm"))
            style_code = clean(detail.get("wkplStylDvcd")) or row["styleCode"]
            addr = clean(detail.get("wkplRoadNmDtlAddr")) or row["addr"]
            kept.append({
                "seq": row["seq"],
                "name": name,
                "staff": staff,
                "industry": industry,
                "industryCode": clean(detail.get("wkplIntpCd")),
                "styleCode": style_code,
                "style": "법인" if style_code == "1" else ("개인" if style_code == "2" else ""),
                "tag": tag_of(name, industry),
                "addr": addr,
                "bizNo": clean(detail.get("bzowrRgstNo")) or row["bizNo"],
                "dong": d["code"],
                "dongName": d["name"],
                "sigungu": d["sigungu"],
                "sido": d["sido"],
                "region": d["region"],
                "lat": 0, "lng": 0, "locationPrecision": "none",
            })
            staff_sum += staff
        kept.sort(key=lambda x: (-x["staff"], x["name"]))

        # 이전 동 데이터에 이미 받아둔 좌표가 있으면 이어받기 (Nominatim 재조회 절약)
        old_coord = {}
        for o in items_by_dong.get(d["code"], []):
            if o.get("addr") and o.get("lat") and o.get("lng"):
                old_coord[o["addr"]] = [o["lat"], o["lng"]]
        for k in kept:
            c = old_coord.get(k["addr"])
            if c:
                k["lat"], k["lng"], k["locationPrecision"] = c[0], c[1], "road"

        items_by_dong[d["code"]] = kept
        dong_state[d["code"]] = {
            "code": d["code"], "name": d["name"], "sido": d["sido"], "sigungu": d["sigungu"],
            "sgguCode": d["sgguCode"], "region": d["region"], "note": d["note"],
            "month": res["ym"],
            "activeCount": res["activeCount"],
            "excludedConstruction": res["excludedConstruction"],
            "detailCap": res["detailCap"],
            "detailScanned": res["detailScanned"],
            "complete": res["complete"],
            "sampled": res["sampled"],
            "partialFetch": res["partialFetch"],
            "kept": len(kept),
            "staffTotal": staff_sum,
            "staffTotalComplete": res["complete"],
            "updatedAt": now_iso(),
            "lastCheckedAt": now_iso(),
        }
        if res["apiError"] and is_quota_error(res["apiError"]):
            budget_exhausted = True
            break
    if budget_exhausted:
        log("[budget] 호출 한도(%d) 또는 API 트래픽 한도 도달 — 남은 동은 다음 실행에서 이어서 처리" % args.budget)

    # 3) 출력 조립 — 설정 파일의 동 순서대로
    items, dongs = [], []
    for d in all_dongs:
        st = dong_state.get(d["code"])
        if not st or not st.get("month"):
            continue
        dongs.append({
            "code": d["code"], "name": d["name"], "sido": d["sido"], "sigungu": d["sigungu"],
            "sgguCode": d["sgguCode"], "region": d["region"], "note": d["note"],
            "month": st.get("month", ""),
            "activeCount": st.get("activeCount"),
            "excludedConstruction": st.get("excludedConstruction", 0),
            "detailCap": st.get("detailCap"),
            "detailScanned": st.get("detailScanned"),
            "complete": st.get("complete", True) is not False,
            "sampled": bool(st.get("sampled")),
            "partialFetch": bool(st.get("partialFetch", False)),
            "kept": st.get("kept", 0),
            "staffTotal": st.get("staffTotal", 0),
            "staffTotalComplete": st.get("staffTotalComplete", True) is not False,
            "updatedAt": st.get("updatedAt", ""),
        })
        items.extend(items_by_dong.get(d["code"], []))
    if not dongs:
        log("[warn] 수집된 동 데이터가 없습니다")

    # 4) 좌표 — 도로명주소 → Nominatim (캐시)
    if args.no_geocode:
        geo_info = None
        for it in items:
            a = clean(it.get("addr"))
            pt = geo_cache["results"].get(a) if a else None
            if isinstance(pt, list) and len(pt) == 2:
                it["lat"], it["lng"], it["locationPrecision"] = pt[0], pt[1], "road"
    else:
        geo_info = geocode_missing(items, geo_cache, args.geocode_max, log)
    geo_cache["updatedAt"] = now_iso()
    write_json_atomic(GEO_PATH, geo_cache)

    write_output(items, dongs, min_staff, log, prev)
    if geo_info:
        log("[geocode] 신규 %d건(성공 %d) · 캐시 %d주소(미해결 %d) · 남은 미조회 %d" % (
            geo_info["looked"], geo_info["found"], geo_info["cached"], geo_info["unresolved"], geo_info["pending"]))

    step_summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if step_summary:
        try:
            with open(step_summary, "a", encoding="utf-8") as f:
                f.write(build_step_summary(items, dongs, client.calls, args.budget, dongs_fetched, dongs_skipped, geo_info, min_staff))
        except Exception:
            pass
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main(sys.argv[1:]))
    except BudgetExceeded:
        print("[fatal] budget exceeded", file=sys.stderr)
        sys.exit(1)
    except KeyboardInterrupt:
        sys.exit(130)
    except Exception as e:
        # 키가 섞일 수 있는 값(URL 등)은 출력하지 않는다.
        msg = str(e).replace(os.environ.get("DATA_GO_KR_API_KEY", "\x00"), "")
        print("[fatal]", type(e).__name__, msg[:200], file=sys.stderr)
        sys.exit(1)

#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
SPOT:ON 정적 좌표·건축물대장 샤드 빌더 (v1 · 2026-12-28)

무료 공공데이터만으로 법정동(10자리 코드) 단위 "좌표 + 건축물대장" 샤드를 만든다.
브라우저가 매번 하던 일(① Worker /api/ledger 로 표제부·총괄표제부 전 페이지 수집 3~8초
② NAVER 지오코딩 1,000~9,000건 38~315초)을 정적 파일 1개(gzip)로 대체하기 위한 데이터.

■ 샤드 구성 (v1)
  {
    "v": 1, "bjd": "1162010100", "name": "봉천동", "sgg": "서울특별시 관악구", "sggCd": "11620",
    "built": "2026-12-28", "source": "...",
    "cols": [20개 컬럼명],                 # titles/recaps 튜플의 컬럼 순서
    "titles": [[...], ...],               # 표제부(trimItem 과 동일 필드) 경량 튜플
    "recaps": [[...], ...],               # 총괄표제부 경량 튜플
    "stats": { ... },                     # 건수·고유주소·좌표 매칭률
    "coords": { "<9자리 필지키>": [lat, lng], ... }   # 필지(san+bun4+ji4)별 좌표
  }
  · 필지키 = (산여부=='1'?'1':'0') + pad4(bun) + pad4(ji)   ← 앱 buildLiveCandidates 의 pkey 와 동일
  · titles/recaps 튜플을 컬럼명으로 펼치면 Worker /api/ledger 가 주던 trimItem 객체와 같은 모양이므로
    앱의 buildLiveCandidates() 를 고치지 않고 그대로 재사용할 수 있다.
  · 좌표를 못 찾은 필지(신축·OSM 누락 등)는 coords 에 없고, 앱이 그 필지만 기존 지오코딩으로 폴백한다(누락 0%).

■ 데이터 소스 (전부 무료)
  ① 건축물대장 표제부·총괄표제부: 국토교통부 건축HUB BldRgstHubService (data.go.kr, DATA_GO_KR_API_KEY)
     - 기본: data.go.kr 직접 호출  (--source direct, 개발계정 10,000콜/일 · 페이지 100건)
     - 대안: 기존 Worker /api/ledger 경유 (--source worker, 페이지 3,000건 단위 nextPage)
  ② 좌표: OpenStreetMap 건물 중심점 (Overpass API, © OpenStreetMap contributors, ODbL)
     - 주소 매칭: ledger.newPlatPlc(도로명주소) ↔ OSM addr:street + addr:housenumber
     - 동 경계: Nominatim 지오코딩(boundary=legal) 폴리곤 → 있으면 폴리곤 안 건물만 사용
     - 좌표를 못 맞춘 주소는 coords 에 넣지 않는다(추정 좌표 금지)
  ※ VWorld LT_C_SPBD / 행안부 도로명주소 위치정보 요약DB 는 이 환경(GitHub Actions 포함 클라우드 IP)에서
    402/502(WAF 차단)·별도 심사 승인이 필요해 1차 소스에서 제외했다. 자세한 내용은 BENCHMARK.md 참고.

사용 예:
  python3 build_shard.py --bjd 3020012100
  python3 build_shard.py --bjd 1162010100 1168010600 3020012100 --out-dir samples
  python3 build_shard.py --bjd 1162010100 --geo none        # 좌표 없이 대장 샤드만
  python3 build_shard.py --bjd 3020012100 --source worker   # Worker 경유

환경변수:
  DATA_GO_KR_API_KEY  (필수, --source direct 일 때만)
"""

import argparse
import concurrent.futures
import gzip
import json
import math
import os
import re
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
LEDGER_BASE = "https://apis.data.go.kr/1613000/BldRgstHubService"
WORKER_BASE = "https://market-map-proxy.yg6072.workers.dev"
NOMINATIM = "https://nominatim.openstreetmap.org/search"
OVERPASS_ENDPOINTS = [
    "https://overpass-api.de/api/interpreter",
    "https://overpass.kumi.systems/api/interpreter",
]
UA = "SPOTON-shard-builder/1.0 (https://yg6072-max.github.io/hub/market-map/ ; yg6072@gmail.com)"

PAGE_SIZE = 100          # data.go.kr numOfRows
MAX_PAGE_NO = 2000
WORKER_ORIGIN = "https://yg6072-max.github.io"

# 샤드 컬럼 순서 (Worker trimItem 과 동일한 20개 필드)
COLS = [
    "mgmBldrgstPk", "bldNm", "dongNm", "platPlc", "newPlatPlc",
    "mainPurpsCdNm", "etcPurps", "hhldCnt", "fmlyCnt", "hoCnt",
    "grndFlrCnt", "ugrndFlrCnt", "totArea", "platArea", "archArea",
    "useAprDay", "platGbCd", "bun", "ji", "mainBldCnt",
]

# 대표 실측 대상 (죽동 코드는 앱의 법정동 표와 data.go.kr 응답으로 확인: 3020012100)
SAMPLE_DONGS = ["1162010100", "1168010600", "3020012100"]


# ──────────────────────────────────────────────────────────────
# 공통 유틸
# ──────────────────────────────────────────────────────────────
class AbortError(RuntimeError):
    """할당량 초과(HTTP 429)·인증 오류 — 남은 호출을 멈추고 지금까지의 결과만 안전 저장한다."""


def log(msg):
    print(msg, file=sys.stderr, flush=True)


def now_iso():
    return time.strftime("%Y-%m-%d")


def clean_text(v):
    if v is None:
        return ""
    return str(v).strip()


def to_int(v, fallback=0):
    if v is None or v == "":
        return fallback
    try:
        s = str(v).strip()
        if s == "":
            return fallback
        return int(float(s))
    except Exception:
        return fallback


def to_num(v, fallback=0):
    if v is None or v == "":
        return fallback
    try:
        n = float(v)
        return n if math.isfinite(n) else fallback
    except Exception:
        return fallback


def http_get(url, timeout=40, headers=None, retries=3, backoff=1.5):
    last = None
    for attempt in range(retries):
        try:
            req = urllib.request.Request(url, headers=headers or {"User-Agent": UA})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.read()
        except urllib.error.HTTPError as e:
            last = e
            if e.code == 429:
                raise AbortError("HTTP 429 Too Many Requests: %s" % url.split("?")[0])
            if e.code in (400, 401, 403, 404):
                break
            time.sleep(backoff * (attempt + 1))
        except Exception as e:  # noqa: BLE001 - 네트워크 오류는 재시도
            last = e
            time.sleep(backoff * (attempt + 1))
    raise RuntimeError("GET 실패 %s (%s)" % (url.split("?")[0], last))


def http_post_form(url, data, timeout=90, headers=None, retries=3, backoff=2.0):
    last = None
    body = urllib.parse.urlencode(data).encode("utf-8")
    for attempt in range(retries):
        try:
            req = urllib.request.Request(url, data=body, headers=headers or {"User-Agent": UA})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.read()
        except urllib.error.HTTPError as e:
            last = e
            if e.code == 429:
                raise AbortError("HTTP 429 Too Many Requests: %s" % url.split("?")[0])
            if e.code in (400, 401, 403, 404):
                break
            time.sleep(backoff * (attempt + 1))
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(backoff * (attempt + 1))
    raise RuntimeError("POST 실패 %s (%s)" % (url, last))


# ──────────────────────────────────────────────────────────────
# ① 건축물대장 (표제부 · 총괄표제부)
# ──────────────────────────────────────────────────────────────
def trim_item(raw):
    """Worker trimItem() 과 같은 20필드로 경량화 (샤드 튜플/객체 공용)."""
    if not isinstance(raw, dict):
        return None
    return {
        "mgmBldrgstPk": clean_text(raw.get("mgmBldrgstPk")),
        "bldNm": clean_text(raw.get("bldNm")),
        "dongNm": clean_text(raw.get("dongNm")),
        "platPlc": clean_text(raw.get("platPlc")),
        "newPlatPlc": clean_text(raw.get("newPlatPlc")),
        "mainPurpsCdNm": clean_text(raw.get("mainPurpsCdNm")),
        "etcPurps": clean_text(raw.get("etcPurps")),
        "hhldCnt": to_int(raw.get("hhldCnt"), 0),
        "fmlyCnt": to_int(raw.get("fmlyCnt"), 0),
        "hoCnt": to_int(raw.get("hoCnt"), 0),
        "grndFlrCnt": to_int(raw.get("grndFlrCnt"), 0),
        "ugrndFlrCnt": to_int(raw.get("ugrndFlrCnt"), 0),
        "totArea": round(to_num(raw.get("totArea"), 0), 2),
        "platArea": round(to_num(raw.get("platArea"), 0), 2),
        "archArea": round(to_num(raw.get("archArea"), 0), 2),
        "useAprDay": clean_text(raw.get("useAprDay")),
        "platGbCd": clean_text(raw.get("platGbCd")),
        "bun": clean_text(raw.get("bun")),
        "ji": clean_text(raw.get("ji")),
        "mainBldCnt": to_int(raw.get("mainBldCnt"), 0),
    }


def _items_of(body):
    items = (body or {}).get("items")
    if items is None:
        return []
    if isinstance(items, dict):
        it = items.get("item")
        if it is None:
            return []
        return it if isinstance(it, list) else [it]
    return items if isinstance(items, list) else []


def _decode_key():
    key = (os.environ.get("DATA_GO_KR_API_KEY") or "").strip()
    if not key:
        raise SystemExit("환경변수 DATA_GO_KR_API_KEY 가 없습니다. (--source worker 로 우회하거나 키를 넣어 주세요)")
    if "%" in key:
        key = urllib.parse.unquote(key)
    return key


def _ledger_page_direct(op, sg, bd, page, key):
    qs = urllib.parse.urlencode({
        "serviceKey": key, "sigunguCd": sg, "bjdongCd": bd,
        "numOfRows": str(PAGE_SIZE), "pageNo": str(page), "_type": "json",
    })
    raw = http_get(LEDGER_BASE + "/" + op + "?" + qs, timeout=35)
    d = json.loads(raw)
    resp = d.get("response") or {}
    head = resp.get("header") or {}
    code = str(head.get("resultCode") or "").strip()
    if code not in ("00", "0", "0000", "03", "3"):
        msg = "data.go.kr 오류 %s %s" % (code, head.get("resultMsg"))
        if code in ("20", "21", "22", "30", "31", "32"):   # 인증·할당량 오류 → 즉시 중단
            raise AbortError(msg)
        raise RuntimeError(msg)
    body = resp.get("body") or {}
    return to_int(body.get("totalCount"), 0), _items_of(body), len(raw)


def fetch_ledger_direct(sg, bd, cache_dir, workers=4):
    """data.go.kr 직접 호출. 페이지별 응답을 캐시 파일로 저장해 재실행을 빠르게 한다."""
    key = _decode_key()
    code_dir = os.path.join(cache_dir, "ledger", sg + bd)
    os.makedirs(code_dir, exist_ok=True)
    t0 = time.time()
    result = {}
    total_bytes = 0
    pages_fetched = 0
    for op in ("getBrTitleInfo", "getBrRecapTitleInfo"):
        cache_file = os.path.join(code_dir, op + ".json")
        if os.path.exists(cache_file):
            with open(cache_file, encoding="utf-8") as f:
                cached = json.load(f)
            result[op] = cached["items"]
            total_bytes += cached.get("bytes", 0)
            pages_fetched += cached.get("pages", 0)
            log("  [ledger cache] %s %s %d건" % (sg + bd, op, len(cached["items"])))
            continue
        op_bytes = 0
        total, first_items, nbytes = _ledger_page_direct(op, sg, bd, 1, key)
        op_bytes += nbytes
        pages = min(MAX_PAGE_NO, max(1, math.ceil(total / PAGE_SIZE)))
        items = list(first_items)
        if pages > 1:
            abort_ev = threading.Event()

            def job(pg):
                for attempt in range(3):
                    try:
                        if abort_ev.is_set():
                            raise AbortError("중단됨")
                        return pg, _ledger_page_direct(op, sg, bd, pg, key)
                    except AbortError:
                        raise
                    except Exception:  # noqa: BLE001
                        if attempt == 2:
                            raise
                        time.sleep(1.5 * (attempt + 1))
            pages_map = {}
            with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as ex:
                futs = [ex.submit(job, pg) for pg in range(2, pages + 1)]
                try:
                    for fut in concurrent.futures.as_completed(futs):
                        pg, (tc, rows, nb) = fut.result()
                        pages_map[pg] = rows
                        op_bytes += nb
                except AbortError:
                    abort_ev.set()
                    for f in futs:
                        f.cancel()
                    raise
            for pg in range(2, pages + 1):
                items.extend(pages_map.get(pg, []))
        trimmed = [t for t in (trim_item(x) for x in items) if t]
        with open(cache_file, "w", encoding="utf-8") as f:
            json.dump({"totalCount": total, "pages": pages, "bytes": int(op_bytes),
                       "items": trimmed}, f, ensure_ascii=False)
        result[op] = trimmed
        total_bytes += op_bytes
        pages_fetched += pages
        log("  [ledger] %s %s %d/%d건 (페이지 %d · %.1fMB 수신)" % (sg + bd, op, len(trimmed), total, pages, op_bytes / 1048576))
    elapsed = time.time() - t0
    return result["getBrTitleInfo"], result["getBrRecapTitleInfo"], {
        "ms": int(elapsed * 1000), "pages": pages_fetched, "bytes": total_bytes, "source": "direct",
    }


def fetch_ledger_worker(sg, bd, cache_dir):
    """기존 Worker /api/ledger 경유(키 없이). 3,000건 단위 nextPage 를 끝까지 이어 받는다."""
    code_dir = os.path.join(cache_dir, "ledger_worker", sg + bd)
    os.makedirs(code_dir, exist_ok=True)
    cache_file = os.path.join(code_dir, "all.json")
    if os.path.exists(cache_file):
        with open(cache_file, encoding="utf-8") as f:
            cached = json.load(f)
        log("  [worker cache] %s %d건" % (sg + bd, len(cached["titles"])))
        return cached["titles"], cached["recaps"], cached.get("meta", {})
    headers = {"User-Agent": UA, "Origin": WORKER_ORIGIN, "Accept": "application/json"}
    t0 = time.time()
    titles, recaps = [], []
    page = 1
    total_bytes = 0
    calls = 0
    total_count = None
    while True:
        url = "%s/api/ledger?type=%s&sigunguCd=%s&bjdongCd=%s&page=%d&cv=16" % (
            WORKER_BASE, "all" if page == 1 else "title", sg, bd, page)
        raw = http_get(url, timeout=90, headers=headers, retries=3, backoff=2.0)
        total_bytes += len(raw)
        calls += 1
        d = json.loads(raw)
        if not d.get("ok"):
            raise RuntimeError("Worker /api/ledger 오류: %s" % (d.get("error") or d.get("message")))
        res = d.get("results") or {}
        tr = res.get("title") or {}
        if page == 1:
            recaps = [t for t in (trim_item(x) for x in ((res.get("recap") or {}).get("items") or [])) if t]
            total_count = to_int(tr.get("totalCount"), 0)
        got = tr.get("items") or []
        for x in got:
            t = trim_item(x)
            if t:
                titles.append(t)
        log("  [worker] %s %s page=%d 누적 %d/%s건" % (sg + bd, "all" if page == 1 else "title", page, len(titles), tr.get("totalCount")))
        # Worker 의 truncated 는 "이 블록(최대 3,000건)만 끝까지 받았는지"이므로 전체 누적 건수로 종료를 판단한다
        if not got or not tr.get("nextPage") or (total_count is not None and len(titles) >= total_count):
            break
        page = int(tr["nextPage"])
    meta = {"ms": int((time.time() - t0) * 1000), "calls": calls, "bytes": total_bytes, "source": "worker"}
    with open(cache_file, "w", encoding="utf-8") as f:
        json.dump({"titles": titles, "recaps": recaps, "meta": meta}, f, ensure_ascii=False)
    return titles, recaps, meta


# ──────────────────────────────────────────────────────────────
# ② 주소 정규화 · 좌표 (OpenStreetMap)
# ──────────────────────────────────────────────────────────────
_NUM_RE = re.compile(r"^\d+(?:-\d+)?$")


def parse_road_addr(s):
    """'서울특별시 관악구 봉천로 227 (봉천동)' → ('봉천로', '227'). 실패 시 None."""
    if not s:
        return None
    s = re.sub(r"\([^)]*\)\s*$", "", str(s).strip()).strip()
    toks = s.split()
    if len(toks) < 2:
        return None
    num = toks[-1]
    if _NUM_RE.match(num):
        i = -1
        if len(toks) >= 3 and toks[-2] == "지하":
            num = "지하" + num
            i = -2
        road = toks[i - 1] if len(toks) + i - 1 >= 0 else ""
        if road:
            return norm_road(road), norm_num(num)
        return None
    # '지하 12' 처럼 공백이 있던 경우
    if len(toks) >= 3 and toks[-2] == "지하" and _NUM_RE.match(toks[-1]):
        return norm_road(toks[-3]), norm_num("지하" + toks[-1])
    return None


def parse_jibun_addr(s):
    """'서울특별시 관악구 봉천동 123-4번지' → ('봉천동', '123-4'). 실패 시 None."""
    if not s:
        return None
    t = re.sub(r"번지\s*$", "", str(s).strip()).strip()
    toks = t.split()
    if len(toks) < 2:
        return None
    num = toks[-1]
    if _NUM_RE.match(num):
        return norm_road(toks[-2]), norm_num(num)
    if len(toks) >= 3 and toks[-2] == "산" and _NUM_RE.match(num):
        return norm_road(toks[-3]), norm_num("산" + num)
    return None


def norm_road(s):
    return re.sub(r"\s+", "", str(s or "")).upper()


def norm_num(s):
    s = re.sub(r"\s+", "", str(s or "")).upper()
    s = s.replace("번지", "")
    return s


def road_key(road, num):
    return road + "|" + num


def parcel_key(rec):
    gb = str(rec.get("platGbCd") if rec.get("platGbCd") is not None else "0").strip()
    san = "1" if gb == "1" else "0"
    bun = re.sub(r"\D", "", str(rec.get("bun") or "")).zfill(4)[-4:]
    ji = re.sub(r"\D", "", str(rec.get("ji") or "")).zfill(4)[-4:]
    return san + bun + ji


def nominatim_boundary(query, cache_dir):
    """동 법정경계 폴리곤(GeoJSON)을 Nominatim 에서 가져와 캐시. 없으면 None."""
    os.makedirs(cache_dir, exist_ok=True)
    safe = re.sub(r"[^0-9A-Za-z가-힣]+", "_", query)[:80]
    cf = os.path.join(cache_dir, "nominatim_" + safe + ".json")
    if os.path.exists(cf):
        with open(cf, encoding="utf-8") as f:
            return json.load(f)
    url = NOMINATIM + "?" + urllib.parse.urlencode({
        "q": query, "format": "json", "polygon_geojson": 1, "limit": 5, "accept-language": "ko",
    })
    data = json.loads(http_get(url, timeout=40, headers={"User-Agent": UA}))
    out = None
    for x in data or []:
        if x.get("class") == "boundary" and (x.get("geojson") or {}).get("type") in ("Polygon", "MultiPolygon"):
            out = {"display_name": x.get("display_name"), "boundingbox": x.get("boundingbox"),
                   "geojson": x.get("geojson"), "kind": "boundary"}
            break
    if out is None:
        # 법정동 경계 폴리곤이 OSM 에 없으면(예: 죽동) place 결과의 경계상자만 보조로 쓴다.
        # 주소 매칭은 도로명+건물번호라 도로명이 시군구 안에서 유일하므로 경계상자로 충분하다.
        for x in data or []:
            if x.get("boundingbox"):
                out = {"display_name": x.get("display_name"), "boundingbox": x.get("boundingbox"),
                       "geojson": None, "kind": "place_bbox"}
                break
    if out is None:
        out = {"display_name": None, "boundingbox": None, "geojson": None, "kind": "none"}
    with open(cf, "w", encoding="utf-8") as f:
        json.dump(out, f, ensure_ascii=False)
    time.sleep(1.1)  # Nominatim 사용 정책: 1 req/s
    return out


def _poly_rings(geojson):
    """GeoJSON Polygon/MultiPolygon → [[ [lng,lat], ... ], ...] (외곽 링만)."""
    if not geojson:
        return []
    t = geojson.get("type")
    c = geojson.get("coordinates") or []
    if t == "Polygon":
        return [c[0]] if c else []
    if t == "MultiPolygon":
        return [poly[0] for poly in c if poly]
    return []


def point_in_rings(lng, lat, rings):
    inside = False
    for ring in rings:
        n = len(ring)
        j = n - 1
        for i in range(n):
            xi, yi = ring[i][0], ring[i][1]
            xj, yj = ring[j][0], ring[j][1]
            if ((yi > lat) != (yj > lat)) and (lng < (xj - xi) * (lat - yi) / (yj - yi + 1e-18) + xi):
                inside = not inside
            j = i
    return inside


def _tiles(bb, step_lat=0.012, step_lng=0.012):
    """boundingbox [s,n,w,e] → 작은 bbox 타일 목록 (Overpass 타임아웃 방지)."""
    s, n, w, e = [float(v) for v in bb]
    out = []
    lat = s
    while lat < n:
        lng = w
        lat2 = min(n, lat + step_lat)
        while lng < e:
            lng2 = min(e, lng + step_lng)
            out.append((lat, lng, lat2, lng2))
            lng = lng2
        lat = lat2
    return out


def fetch_osm_buildings(bb, cache_dir, tag, step=0.012):
    """Overpass 로 bbox 안 건물(way/relation) 중심점+태그를 타일별로 수집(캐시)."""
    os.makedirs(cache_dir, exist_ok=True)
    tile_dir = os.path.join(cache_dir, "osm_" + tag)
    os.makedirs(tile_dir, exist_ok=True)
    feats = []
    ep_i = 0
    for (s, w, n, e) in _tiles(bb, step, step):
        tname = "%.4f_%.4f_%.4f_%.4f.json" % (s, w, n, e)
        tf = os.path.join(tile_dir, tname)
        if os.path.exists(tf):
            with open(tf, encoding="utf-8") as f:
                els = json.load(f)
        else:
            q = ('[out:json][timeout:120];('
                 'way["building"](%.6f,%.6f,%.6f,%.6f);'
                 'relation["building"](%.6f,%.6f,%.6f,%.6f);'
                 ');out center tags;' % (s, w, n, e, s, w, n, e))
            els = None
            last = None
            for attempt in range(4):
                ep = OVERPASS_ENDPOINTS[ep_i % len(OVERPASS_ENDPOINTS)]
                try:
                    raw = http_post_form(ep, {"data": q}, timeout=150, headers={"User-Agent": UA})
                    els = json.loads(raw).get("elements") or []
                    break
                except Exception as ex:  # noqa: BLE001
                    last = ex
                    ep_i += 1
                    time.sleep(2.0 * (attempt + 1))
            if els is None:
                raise RuntimeError("Overpass 실패 tile=%s (%s)" % (tname, last))
            with open(tf, "w", encoding="utf-8") as f:
                json.dump(els, f, ensure_ascii=False)
        feats.extend(els)
    return feats


def build_osm_index(elements, rings=None):
    """OSM 건물 목록 → (주소 인덱스, 이름 인덱스).
       주소 인덱스 key = '도로명|번호' → [sumLat, sumLng, n] (같은 주소 여러 동 → 평균=단지 중심)."""
    addr = {}
    names = {}
    used = 0
    for el in elements:
        c = el.get("center") or {}
        lat, lng = c.get("lat"), c.get("lon")
        if lat is None or lng is None:
            continue
        if rings and not point_in_rings(lng, lat, rings):
            continue
        used += 1
        tags = el.get("tags") or {}
        st = tags.get("addr:street")
        hn = tags.get("addr:housenumber")
        if st and hn:
            # '덕암구길 12-3' 처럼 도로명과 번호가 addr:street 에 같이 있던 경우도 처리
            m = re.match(r"^(.*?)\s+(\d+(?:-\d+)?)$", str(st).strip())
            road, num = (m.group(1), m.group(2)) if (m and not hn) else (st, hn)
            k = road_key(norm_road(road), norm_num(num))
            a = addr.get(k)
            if a is None:
                addr[k] = [float(lat), float(lng), 1]
            else:
                a[0] += float(lat)
                a[1] += float(lng)
                a[2] += 1
        nm = tags.get("name")
        if nm:
            nk = norm_road(nm)
            names.setdefault(nk, []).append((float(lat), float(lng)))
    return addr, names, used


def geocode_from_osm(titles, recaps, cache_dir, bjd, sgg, name, boundary_bb=None):
    """표제부·총괄 레코드 → 필지별 좌표 사전 + 매칭 통계."""
    t0 = time.time()
    # 1) 동 경계 (Nominatim). 경계가 없으면 경계상자(또는 받은 bb)만 사용
    bnd = None
    cands = []
    sido = (sgg or "").split()[0] if sgg else ""
    if sgg:
        cands.append("%s, %s" % (name, sgg))
    if sido and sgg != sido:
        cands.append("%s, %s" % (name, sido))
    cands.append(name)
    for q in cands:
        bnd = nominatim_boundary(q, cache_dir)
        if bnd and (bnd.get("geojson") or bnd.get("boundingbox")):
            break
    rings = _poly_rings(bnd.get("geojson") if bnd else None)
    bb = None
    if rings:
        xs = [p[0] for r in rings for p in r]
        ys = [p[1] for r in rings for p in r]
        bb = [min(ys), max(ys), min(xs), max(xs)]
    elif bnd and bnd.get("boundingbox"):
        b = bnd["boundingbox"]
        bb = [float(b[0]), float(b[1]), float(b[2]), float(b[3])]
    elif boundary_bb:
        bb = boundary_bb
    if not bb:
        raise RuntimeError("동 경계/bbox 를 확인할 수 없습니다: " + name)

    els = fetch_osm_buildings(bb, cache_dir, bjd)
    addr_idx, name_idx, used = build_osm_index(els, rings if rings else None)

    # 2) 레코드 매칭: 도로명주소(1차) → 건물명 유일 일치(2차)
    addr_hits = 0
    name_hits = 0
    parcel_coords = {}   # pkey → [sumLat, sumLng, n]
    parcels_all = set()
    unique_addr = set()
    matched_addr = set()
    unmatched_samples = []
    for rec in list(titles) + list(recaps):
        pk = parcel_key(rec)
        parcels_all.add(pk)
        ra = parse_road_addr(rec.get("newPlatPlc"))
        if ra:
            rk = road_key(*ra)
            unique_addr.add(rk)
        pt = None
        if ra and road_key(*ra) in addr_idx:
            a = addr_idx[road_key(*ra)]
            pt = (a[0] / a[2], a[1] / a[2])
            matched_addr.add(road_key(*ra))
            addr_hits += 1
        if pt is None:
            nm = norm_road(rec.get("bldNm"))
            cands = name_idx.get(nm) if nm else None
            if cands and len(cands) == 1:
                pt = cands[0]
                name_hits += 1
        if pt is not None:
            pc = parcel_coords.get(pk)
            if pc is None:
                parcel_coords[pk] = [pt[0], pt[1], 1]
            else:
                pc[0] += pt[0]
                pc[1] += pt[1]
                pc[2] += 1
        elif ra and len(unmatched_samples) < 15:
            unmatched_samples.append(rec.get("newPlatPlc"))

    coords = {}
    for pk, v in parcel_coords.items():
        coords[pk] = [round(v[0] / v[2], 6), round(v[1] / v[2], 6)]

    stats = {
        "provider": "osm",
        "osmElements": len(els),
        "osmUsed": used,
        "osmAddrKeys": len(addr_idx),
        "records": len(titles) + len(recaps),
        "parcels": len(parcels_all),
        "parcelsWithCoord": len(coords),
        "parcelRate": round(len(coords) / len(parcels_all), 4) if parcels_all else 0,
        "uniqueAddr": len(unique_addr),
        "matchedAddr": len(matched_addr),
        "addrRate": round(len(matched_addr) / len(unique_addr), 4) if unique_addr else 0,
        "addrHits": addr_hits,
        "nameHits": name_hits,
        "ms": int((time.time() - t0) * 1000),
        "unmatchedSamples": unmatched_samples,
    }
    return coords, stats


def geocode_from_naver(titles, recaps, cache_dir, workers=16):
    """앱이 쓰는 NAVER Maps 지오코더(공개 Client ID · JS SDK 와 같은 geocode-js 엔드포인트)로
       모든 레코드의 주소를 좌표로 바꿔 필지별 좌표 사전을 만든다.
       · 캐시(.cache/naver_geo.json)에 질의 문자열→좌표/None 을 저장해 재실행·동 겹침을 재사용
       · 1차: 도로명주소(newPlatPlc) → 실패분만 2차: 괄호·번지 제거 변형 + 지번주소(platPlc)
       - 좌표를 못 찾은 주소는 추정하지 않고 그대로 비워 둔다(앱이 실시간 폴백)."""
    t0 = time.time()
    os.makedirs(cache_dir, exist_ok=True)
    cache_file = os.path.join(cache_dir, "naver_geo.json")
    cache = {}
    if os.path.exists(cache_file):
        try:
            with open(cache_file, encoding="utf-8") as f:
                cache = json.load(f)
        except Exception:  # noqa: BLE001
            cache = {}

    def strip_variants(s):
        s = (s or "").strip()
        if not s:
            return []
        out = [s]
        a = re.sub(r"\([^)]*\)\s*$", "", s).strip()
        if a and a not in out:
            out.append(a)
        b = re.sub(r"번지\s*$", "", a).strip()
        if b and b not in out:
            out.append(b)
        return out

    # 레코드 → 시도할 질의 목록
    rec_queries = []
    all_q = set()
    for rec in list(titles) + list(recaps):
        qs = strip_variants(rec.get("newPlatPlc"))
        for q in strip_variants(rec.get("platPlc")):
            if q not in qs:
                qs.append(q)
        rec_queries.append((rec, qs))
        for q in qs:
            all_q.add(q)

    abort_state = {"reason": None}

    def fetch_into_cache(queries):
        todo = [q for q in queries if q not in cache]
        if not todo or abort_state["reason"]:
            return 0, 0
        n_hit = 0
        n_miss = 0
        done = [0]
        abort_ev = threading.Event()

        def save():
            tmp = cache_file + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(cache, f, ensure_ascii=False)
            os.replace(tmp, cache_file)

        def job(q):
            if abort_ev.is_set():
                return q, None, "ABORT"
            for attempt in range(3):
                try:
                    pt = naver_geocode_one(q)
                    return q, pt, None
                except AbortError as e:
                    abort_ev.set()
                    abort_state["reason"] = str(e)[:160]
                    return q, None, "ABORT"
                except Exception as e:  # noqa: BLE001
                    if attempt == 2:
                        return q, None, str(e)[:120]
                    time.sleep(0.8 * (attempt + 1))

        with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as ex:
            for q, pt, err in ex.map(job, todo):
                done[0] += 1
                if err == "ABORT":
                    break
                if err:
                    # 일시 오류는 캐시하지 않는다(다음 실행에 재시도)
                    continue
                cache[q] = [pt[0], pt[1]] if pt else None
                if pt:
                    n_hit += 1
                else:
                    n_miss += 1
                if done[0] % 250 == 0:
                    save()  # 진행 저장 — 오래 걸리는 동(봉천동)을 중간에 끊겨도 이어서 진행
        save()
        return n_hit, n_miss

    # 1차: 첫 질의(도로명주소 우선)부터 전부 병렬
    primary = []
    seen = set()
    for rec, qs in rec_queries:
        if qs and qs[0] not in seen:
            seen.add(qs[0])
            primary.append(qs[0])
    h1, m1 = fetch_into_cache(primary)

    # 2차: 1차에서 못 찾은 레코드의 대체 질의(괄호 제거·지번)
    second = set()
    for rec, qs in rec_queries:
        if qs and cache.get(qs[0]):
            continue
        for q in qs[1:]:
            if cache.get(q) is None:
                second.add(q)
    h2, m2 = fetch_into_cache(sorted(second))

    # 레코드 → 좌표 → 필지 평균
    parcel_coords = {}
    parcels_all = set()
    targets = set()
    hit_addr = set()
    miss_samples = []
    for rec, qs in rec_queries:
        pk = parcel_key(rec)
        parcels_all.add(pk)
        if qs:
            targets.add(qs[0])
        pt = None
        for q in qs:
            v = cache.get(q)
            if v:
                pt = v
                break
        if pt:
            if qs:
                hit_addr.add(qs[0])
            pc = parcel_coords.get(pk)
            if pc is None:
                parcel_coords[pk] = [pt[0], pt[1], 1]
            else:
                pc[0] += pt[0]
                pc[1] += pt[1]
                pc[2] += 1
        elif qs and len(miss_samples) < 15:
            miss_samples.append(qs[0])

    coords = {pk: [round(v[0] / v[2], 6), round(v[1] / v[2], 6)] for pk, v in parcel_coords.items()}
    n_with_q = sum(1 for r, qs in rec_queries if qs)
    stats = {
        "provider": "naver-js-geocoder",
        "records": len(rec_queries),
        "recordsWithAddr": n_with_q,
        "parcels": len(parcels_all),
        "parcelsWithCoord": len(coords),
        "parcelRate": round(len(coords) / len(parcels_all), 4) if parcels_all else 0,
        "uniqueAddr": len(targets),
        "matchedAddr": len(hit_addr),
        "addrRate": round(len(hit_addr) / len(targets), 4) if targets else 0,
        "callsPass1": h1 + m1, "hitPass1": h1,
        "callsPass2": h2 + m2, "hitPass2": h2,
        "aborted": abort_state["reason"],
        "ms": int((time.time() - t0) * 1000),
        "unmatchedSamples": miss_samples,
    }
    return coords, stats


NAVER_GEO_URL = "https://maps.apigw.ntruss.com/map-geocode/v2/geocode-js"
# 공개 Client ID — index.html 의 NAVER_CLIENT_ID (NCP Maps Application `cvsmaps`, 공개 값)
NAVER_NCP_KEY_ID = os.environ.get("NAVER_MAP_CLIENT_ID", "fbpzxl5c5k")
NAVER_GEO_REF = "https://yg6072-max.github.io/hub/market-map/"


def naver_geocode_one(q, timeout=15):
    qs = urllib.parse.urlencode({
        "query": q, "count": 1,
        "X-NCP-APIGW-API-KEY-ID": NAVER_NCP_KEY_ID, "url": NAVER_GEO_REF,
    })
    req = urllib.request.Request(NAVER_GEO_URL + "?" + qs, headers={
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/131 Safari/537.36",
        "Referer": NAVER_GEO_REF, "Origin": "https://yg6072-max.github.io",
    })
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            d = json.loads(r.read())
    except urllib.error.HTTPError as e:
        if e.code in (429, 401, 403):
            raise AbortError("NAVER geocode HTTP %d" % e.code)
        raise
    arr = d.get("addresses") or []
    if not arr:
        return None
    a = arr[0]
    try:
        return (float(a.get("y")), float(a.get("x")))
    except Exception:  # noqa: BLE001
        return None


# ──────────────────────────────────────────────────────────────
# ③ 샤드 조립 · 출력
# ──────────────────────────────────────────────────────────────
def to_tuple(rec):
    out = []
    for k in COLS:
        v = rec.get(k)
        if isinstance(v, str):
            out.append(v)
        elif isinstance(v, float):
            out.append(round(v, 2))
        elif isinstance(v, int):
            out.append(v)
        else:
            out.append("" if v is None else v)
    return out


def sgg_from_dong_name(titles, recaps, bjd):
    """표제부 platPlc / newPlatPlc 앞부분에서 시도·시군구를 뽑는다."""
    for rec in list(titles[:20]) + list(recaps[:20]):
        for s in (rec.get("platPlc"), rec.get("newPlatPlc")):
            if s:
                toks = s.split()
                if len(toks) >= 3:
                    return toks[0], toks[1]
    return "", ""


def build_one(bjd, args):
    sg, bd = bjd[:5], bjd[5:10]
    log("\n=== %s (%s / %s) ===" % (bjd, sg, bd))
    t0 = time.time()
    if args.source == "worker":
        titles, recaps, fmeta = fetch_ledger_worker(sg, bd, args.cache_dir)
    else:
        titles, recaps, fmeta = fetch_ledger_direct(sg, bd, args.cache_dir, workers=args.workers)

    # 동 이름·시도·시군구: platPlc 예) '서울특별시 관악구 봉천동 1-2번지' / '충청북도 청주시 흥덕구 복대동 1337번지' / '세종특별자치시 소담동 521번지'
    # → 마지막 숫자(번지) 토큰(및 선택적 '산')을 떼고, 그 앞 토큰이 동·리 이름, 그 앞이 시도·시군구.
    name, sgg, sido = "", "", ""
    for rec in titles[:80]:
        toks = [t for t in (rec.get("platPlc") or "").split() if t]
        if len(toks) < 2:
            continue
        i = len(toks) - 1
        if i >= 1 and re.search(r"\d", toks[i]) and ("번지" in toks[i] or _NUM_RE.match(re.sub(r"번지$", "", toks[i]))):
            i -= 1
        if i >= 1 and toks[i] == "산":
            i -= 1
        if i < 1 or i == 0:
            continue
        name = toks[i]
        sido = toks[0]
        sgg = " ".join(toks[1:i])
        break
    if not name:
        # newPlatPlc 의 '(동)' 표기에서
        for rec in titles[:80]:
            m = re.search(r"\(([^)]+)\)\s*$", rec.get("newPlatPlc") or "")
            if m:
                name = m.group(1)
                break
    sgg_full = (sido + " " + sgg).strip()

    coords, gstats = {}, {"provider": "none"}
    if args.geo == "naver":
        try:
            coords, gstats = geocode_from_naver(titles, recaps, args.cache_dir, workers=args.geo_workers)
        except Exception as e:  # noqa: BLE001 - 좌표 실패해도 대장 샤드는 만든다(앱이 폴백)
            log("  [geo] NAVER 좌표 실패 — 좌표 없이 진행: %s" % e)
            gstats = {"provider": "naver-js-geocoder", "error": str(e)[:200]}
    elif args.geo == "osm":
        try:
            coords, gstats = geocode_from_osm(titles, recaps, args.cache_dir, bjd, sgg_full, name)
        except Exception as e:  # noqa: BLE001 - 좌표 실패해도 대장 샤드는 만든다(앱이 폴백)
            log("  [geo] OSM 좌표 실패 — 좌표 없이 진행: %s" % e)
            gstats = {"provider": "osm", "error": str(e)[:200]}

    shard = {
        "v": 1,
        "bjd": bjd,
        "name": name,
        "sgg": sgg_full,
        "sggCd": sg,
        "built": now_iso(),
        "source": ("국토교통부 건축HUB 건축물대장 표제부·총괄표제부(BldRgstHubService)"
                   + (" + NAVER Maps 지오코딩 좌표" if gstats.get("provider") == "naver-js-geocoder" and coords else
                      " + OpenStreetMap 건물 중심점 © OpenStreetMap contributors (ODbL)" if gstats.get("provider") == "osm" and coords else "")),
        "cols": COLS,
        "stats": {
            "titles": len(titles), "recaps": len(recaps),
            "coords": len(coords),
            "geo": gstats,
            "fetch": fmeta,
        },
        "titles": [to_tuple(r) for r in titles],
        "recaps": [to_tuple(r) for r in recaps],
        "coords": coords,
    }

    os.makedirs(args.out_dir, exist_ok=True)
    raw = json.dumps(shard, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    gz = gzip.compress(raw, compresslevel=9, mtime=0)
    raw_path = os.path.join(args.out_dir, bjd + ".json")
    gz_path = os.path.join(args.out_dir, bjd + ".json.gz")
    with open(raw_path, "wb") as f:
        f.write(raw)
    with open(gz_path, "wb") as f:
        f.write(gz)

    total_ms = int((time.time() - t0) * 1000)
    result = {
        "bjd": bjd, "name": name, "sgg": sgg_full,
        "titles": len(titles), "recaps": len(recaps), "coords": len(coords),
        "rawBytes": len(raw), "gzBytes": len(gz), "gzRatio": round(len(gz) / len(raw), 4) if raw else 0,
        "buildMs": total_ms, "fetch": fmeta, "geo": gstats,
        "rawPath": raw_path, "gzPath": gz_path,
        "abort": gstats.get("aborted") if args.geo == "naver" else None,
    }
    with open(os.path.join(args.cache_dir, "report_%s.json" % bjd), "w", encoding="utf-8") as f:
        json.dump(result, f, ensure_ascii=False, indent=1)
    log("  완료: titles %d · recaps %d · coords %d · raw %.0fKB → gz %.0fKB (%.1f%%)" % (
        len(titles), len(recaps), len(coords), len(raw) / 1024, len(gz) / 1024,
        100.0 * len(gz) / max(1, len(raw))))
    return result


def update_manifest(out_dir, results):
    mf_path = os.path.join(out_dir, "manifest.json")
    mf = {"v": 1, "built": now_iso(), "dongs": {}}
    if os.path.exists(mf_path):
        try:
            with open(mf_path, encoding="utf-8") as f:
                mf = json.load(f)
        except Exception:  # noqa: BLE001
            pass
    mf.setdefault("v", 1)
    mf["built"] = now_iso()
    mf.setdefault("dongs", {})
    for r in results:
        mf["dongs"][r["bjd"]] = {
            "file": r["bjd"] + ".json.gz",
            "json": r["bjd"] + ".json",
            "name": r["name"], "sgg": r["sgg"],
            "titles": r["titles"], "recaps": r["recaps"], "coords": r["coords"],
            "addrRate": (r.get("geo") or {}).get("addrRate"),
            "rawBytes": r["rawBytes"], "gzBytes": r["gzBytes"], "built": now_iso(),
        }
    with open(mf_path, "w", encoding="utf-8") as f:
        json.dump(mf, f, ensure_ascii=False, indent=1)
    return mf_path


def main():
    ap = argparse.ArgumentParser(description="SPOT:ON 정적 좌표·건축물대장 샤드 빌더")
    ap.add_argument("--bjd", nargs="+", default=SAMPLE_DONGS, help="10자리 법정동코드 (여러 개)")
    ap.add_argument("--source", choices=["direct", "worker"], default="direct")
    ap.add_argument("--geo", choices=["naver", "osm", "none"], default="osm")
    ap.add_argument("--out-dir", default=os.path.join(HERE, "samples"))
    ap.add_argument("--cache-dir", default=os.path.join(HERE, ".cache"))
    ap.add_argument("--workers", type=int, default=4)
    ap.add_argument("--geo-workers", type=int, default=16)
    args = ap.parse_args()
    os.makedirs(args.cache_dir, exist_ok=True)
    results = []
    aborted = False
    for bjd in args.bjd:
        bjd = re.sub(r"\D", "", bjd)
        if len(bjd) != 10:
            log("건너뜀(10자리 아님): " + bjd)
            continue
        try:
            r = build_one(bjd, args)
        except AbortError as e:
            log("!! 할당량/인증 오류로 즉시 중단: %s — 지금까지 성공한 %d동만 저장" % (e, len(results)))
            aborted = True
            break
        results.append(r)
        update_manifest(args.out_dir, results)   # 동별 중간 저장 — 중간에 끊겨도 여기까지는 남는다
        if r.get("abort"):
            log("!! 지오코딩 중단(%s) — %s 는 부분 좌표(%d/%d)로 저장하고 멈춤" % (
                r.get("abort"), r.get("name"), r.get("coords", 0), (r.get("geo") or {}).get("parcels", 0)))
            aborted = True
            break
    mf = update_manifest(args.out_dir, results)
    print("\n== 요약 ==")
    for r in results:
        print("%s %s | 표제부 %d · 총괄 %d | 좌표 %d (주소 일치 %.1f%% · 필지 %.1f%%) | raw %.0fKB → gz %.0fKB | %.1fs" % (
            r["bjd"], r["name"], r["titles"], r["recaps"], r["coords"],
            100 * (r.get("geo") or {}).get("addrRate", 0), 100 * (r.get("geo") or {}).get("parcelRate", 0),
            r["rawBytes"] / 1024, r["gzBytes"] / 1024, r["buildMs"] / 1000))
    print("manifest: " + mf)
    if aborted:
        print("!! 중단됨(할당량/인증) — %d동까지 저장" % len(results))
        sys.exit(2)


if __name__ == "__main__":
    main()

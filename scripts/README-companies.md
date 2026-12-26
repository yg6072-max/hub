# SPOT:ON 기업정보 수집 파이프라인 (국민연금 가입 사업장 3046071 · GitHub Actions)

Cloudflare Worker 대역에서 `data.go.kr`이 `HTTP 503 SERVICETIMEOUT_ERROR(05)`를 반환하기 때문에,
**GitHub Actions(일반 서버 IP)** 에서 국민연금공단 「국민연금 가입 사업장 내역」(`3046071`)을 수집해
정적 JSON 스냅샷으로 GitHub Pages 에 올리는 무료 파이프라인입니다.

```
scripts/companies-areas.json        수집 대상 법정동 47곳 (대전 5구 32동 + 서울 강남·송파·영등포 8동 + 부산 해운대 2동 + 세종 3동 + 인천 연수 2동) · 동별 detailCap
scripts/fetch_companies.py          수집 스크립트 (표준 라이브러리만, Python 3.9+)
scripts/github-workflow-update-companies.yml   워크플로 원본 → GitHub 웹에서 .github/workflows/update-companies.yml 로 등록 (아래 1-0)
market-map/data/companies-sample.json           전체 스냅샷 (공개 URL: https://yg6072-max.github.io/hub/market-map/data/companies-sample.json)
market-map/data/companies/companies-{region}.json   권역별 분할 (daejeon · seoul · busan · sejong · incheon)
market-map/data/company-geocodes.json           도로명주소 → 좌표 캐시 (OpenStreetMap Nominatim, ODbL)
```

## 1. 최초 1회 설정 (약 2분)

### 1-0. 워크플로 파일 등록 (GitHub 웹 UI 에서 1회)

이 저장소에 연결된 GitHub App 토큰은 `.github/workflows/*` 파일을 푸시할 `workflows` 권한이 없어(푸시 거부됨),
워크플로 파일은 웹 UI 로 한 번 올려야 합니다.

1. https://github.com/yg6072-max/hub → **Add file → Create new file**
2. 파일 이름: `.github/workflows/update-companies.yml`
3. 내용: `scripts/github-workflow-update-companies.yml` 파일 전체를 그대로 복사해 붙여넣기
4. **Commit changes…** → Commit (main 브랜치)

### 1-1. GitHub Secret 등록 (약 1분)

1. https://github.com/yg6072-max/hub/settings/secrets/actions 접속
2. **New repository secret**
3. Name: `DATA_GO_KR_API_KEY` / Secret: 공공데이터포털 3046071 개발계정 **일반 인증키** (Encoding·Decoding 둘 다 가능)
4. Add secret → 끝. 이 워크플로가 쓰는 시크릿은 이것 하나입니다.

Secrets 가 없으면 워크플로가 `Check secret` 단계에서 안내 문구를 내고 즉시 멈춥니다(키 없이 API 호출 안 함).
저장소 Actions 가 꺼져 있으면 Actions 탭에서 한 번 활성화해 주세요.

## 2. 수동 실행

GitHub → Actions → **SPOT:ON 기업정보 갱신 (국민연금 3046071)** → *Run workflow*

| 입력 | 기본 | 설명 |
|---|---|---|
| `budget` | 6500 | 이번 실행 최대 API 호출 수 (개발계정 10,000/일, 여유 확보) |
| `force` | false | 기준월이 같아도 강제 재수집 |
| `only` | (전체) | 쉼표 구분 10자리 법정동코드 (예: `3020012100,3020011100`) |
| `geocode_max` | 600 | 이번 실행에서 새로 지오코딩할 도로명주소 최대 수 (Nominatim 1req/s) |

로컬 실행:

```bash
DATA_GO_KR_API_KEY=... python3 scripts/fetch_companies.py --budget=6500 --geocode-max=600
# 옵션: --force  --only=CODE[,CODE]  --no-probe  --geocode-only  --no-geocode  --include-construction  --min-staff=N
```

## 3. 동작 방식 (API 호출 한도 보호)

1. **동당 1콜 프로브**: 목록 1페이지 1행만 받아 최신 기준월(`dataCrtYm`, 예 `202611`)을 확인.
   저장된 기준월과 같으면 그 동은 건너뜀 → **평소 주간 실행은 47콜만 사용**하고 데이터가 그대로면 커밋도 없음.
2. **새 기준월**이 나오면 오래된 동부터 예산(budget) 안에서:
   - 목록 `getBassInfoSearchV2` 을 100행씩 페이지네이션(최신월만, `wkplJnngStcd=1` 재직만)
   - 건설 일용·공사 협력업체(상호에 `일용`·`(상용)` 포함)는 기본 제외 (`--include-construction` 으로 포함)
   - 상세 `getDetailInfoSearchV2?seq=` 로 **직원수 `jnngpCnt` · 업종명 `vldtVlKrnNm` · 업종코드 `wkplIntpCd`** 조회 (동시 3)
   - **가입자수 ≥ 10명** 사업장만 저장 (원장 자체가 "3인 이상 법인 + 10인 이상 개인사업장" 기준)
3. **동별 detailCap**: 큰 동은 상세조회 건수 제한(예: 여의도 150, 송도 120). 우선순위는
   ① 개인사업장(`wkplStylDvcd=2`) → ② 법인형 상호(주식회사·㈜·재단·병원·연구원 등) → ③ 나머지 법인.
   3046071 원장은 "3인 이상 법인 + 10인 이상 개인사업장" 기준이라 개인사업장은 10명 이상이 거의 확정(죽동 12/12)이고, 법인은 3~9인 소법인이 많아 10명 이상 비율이 낮습니다(서울 큰 동 법인형 중 약 10~15%).
   따라서 한도가 걸린 큰 동은 개인(10명 이상 개인사업장) 중심으로 채워집니다 — `sampled:true`·`complete:false` 로 표시(다음 주에 같은 달을 다시 받지 않음).
   예산·트래픽 한도로 중간에 끊긴 동만 `partialFetch:true` 로 남아 다음 실행에서 이어 받음.
4. **좌표**: API 응답에는 좌표·건물번호가 없고 도로명까지만 제공 → 도로명주소를
   **OpenStreetMap Nominatim**(`countrycodes=kr`, 1.1초 간격, UA 지정)으로 지오코딩해 **도로 중심점** 좌표로 저장.
   결과는 `company-geocodes.json` 에 캐시(찾지 못한 주소는 `null` 로 남겨 재조회 안 함).
   `locationPrecision:"road"` = 도로명 기준 근사(수십~수백 m 오차 가능), `"none"` = 주소 없음/미해석.
5. **변경분만 커밋**: data 3종(`companies-sample.json`, `company-geocodes.json`, `companies/`) 중 바뀐 게 있을 때만 자동 커밋·푸시.

## 4. `companies-sample.json` 스키마

```jsonc
{
  "ok": true,
  "source": "국민연금공단_국민연금 가입 사업장 내역 (3046071)",
  "sourceUrl": "https://www.data.go.kr/data/3046071/openapi.do",
  "generatedAt": "2026-12-26T10:16:00.000Z",
  "month": "202611",                 // 기준월(자료생성년월 dataCrtYm, 약 1개월 지연)
  "minStaff": 10,
  "counts": { "dongs": 47, "dongsComplete": 22, "dongsSampled": 25, "workplaces": 2825, "staffTotal": 86280, "withCoords": 2776 },
  "detailCovered": 2825, "detailPending": 0,
  "regions": ["daejeon", "seoul", "busan", "sejong", "incheon"],
  "regionFiles": { "daejeon": "companies/companies-daejeon.json", ... },
  "dongs": [{
    "code": "3020012100", "name": "죽동", "sido": "대전광역시", "sigungu": "유성구", "sgguCode": "30200",
    "region": "daejeon", "note": "…",
    "month": "202611", "activeCount": 133, "excludedConstruction": 7,
    "detailCap": 400, "detailScanned": 126, "complete": true, "sampled": false, "partialFetch": false,
    "kept": 69, "staffTotal": 2665, "staffTotalComplete": true,
    "updatedAt": "2026-12-26T09:25:01.000Z"
  }],
  "items": [{
    "seq": 6596967,                  // 상세조회 키(월별 원장 행 식별자)
    "name": "(주)소프트아이텍",
    "staff": 285,                    // jnngpCnt — 국민연금 가입자수(직원수 추정치)
    "industry": "컴퓨터 제조업",      // vldtVlKrnNm — 업종명(원본 그대로; 'BIZ_NO미존재사업장'·'해당없음' 같은 원본 표기도 있음)
    "industryCode": "300100",        // wkplIntpCd — 업종코드
    "styleCode": "1", "style": "법인",  // wkplStylDvcd 1=법인, 2=개인
    "tag": "biz",                    // biz|public|welfare|finance|school|childcare|apt|construction (이름·업종 기반 참고 분류)
    "addr": "대전광역시 유성구 죽동로",   // wkplRoadNmDtlAddr — 건물번호 없는 도로명까지만
    "bizNo": "314813****",           // bzowrRgstNo — 사업자등록번호(원본 마스킹)
    "dong": "3020012100", "dongName": "죽동", "sigungu": "유성구", "sido": "대전광역시", "region": "daejeon",
    "lat": 36.374412, "lng": 127.335194,   // 도로명 기준 근사 좌표 (없으면 0,0)
    "locationPrecision": "road"      // road | none
  }]
}
```

- 권역별 분할 파일(`companies/companies-{region}.json`)은 같은 스키마 + `"region":"daejeon"` 이며 해당 권역의 `dongs`·`items` 만 담습니다(지도에서 권역만 필요할 때 로드).
- `dongs[].complete=false & sampled=true` → 그 동은 `detailCap` 으로 상세를 일부만 조회한 **샘플**(`staffTotal` 도 부분합).
- `dongs[].complete=true` → 그 동의 재직 사업장(건설 일용 제외)을 전수 상세조회.
- **근무형태(주간/야간/교대)는 원본 API 에 없는 필드**라 저장하지 않았습니다. `industry`·`tag` 를 참고 배지용으로만 쓸 수 있습니다.

## 5. 원본 API 메모 (실측)

- 목록 `getBassInfoSearchV2`: `ldongAddrMgplDgCd`(2) + `ldongAddrMgplSgguCd`(3) + `ldongAddrMgplSgguEmdCd`(3) + `pageNo` + `numOfRows(≤100)`.
  응답은 `dataCrtYm` 내림차순(12개월분 누적, `dataCrtYm` 요청 파라미터는 무시됨).
- 상세 `getDetailInfoSearchV2?seq=`: `jnngpCnt`(가입자수) · `vldtVlKrnNm`(업종명) · `wkplIntpCd`(업종코드) · `wkplStylDvcd` · `wkplRoadNmDtlAddr` 등. `seq` 필수(다건 조회 불가).
- `getPdAcctoSttusInfoSearchV2?seq=`(월 신규/상실 인원)는 현재 저장하지 않음(직원수와 별개 콜이라 호출 한도 보호를 위해 생략).
- 한도: 개발계정 10,000콜/일. 이 파이프라인의 전 권역 1회 전체 갱신 실측 ≈ 6,900콜(47동, 2026-12 기준).

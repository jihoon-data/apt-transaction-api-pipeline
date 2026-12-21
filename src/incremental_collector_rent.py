import os
import time
import tempfile
import threading
import requests
import pandas as pd
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta
from google.cloud import bigquery
from concurrent.futures import ThreadPoolExecutor, as_completed
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

PROJECT_ID = "project-c73b2fff-7ef3-4ce1-9a3"
DATASET_ID = "apt_dataset"
TARGET_TABLE = f"{PROJECT_ID}.{DATASET_ID}.rent_raw"
STAGING_TABLE = f"{PROJECT_ID}.{DATASET_ID}.rent_staging"
API_KEY = os.environ.get("DEAL_API_KEY")

NUM_OF_ROWS = 1000
MAX_WORKERS = 10
STOP_EVENT = threading.Event()  # 한도 초과·실패 누적·시간 초과 시 전체 중단 신호
STOP_REASON = []                # 중단 사유 (첫 사유만 기록)
START_TIME = time.monotonic()
MAX_RUNTIME_SEC = 25 * 60       # 수집 단계 전체 시간 상한. 넘으면 중단
MAX_FAILURES = 20               # 실패가 이만큼 쌓이면 중단 (실패가 1건만 있어도 어차피 적재하지 않으므로)
SLOW_REQUEST_SEC = 10           # 이보다 오래 걸린 요청은 로그에 남김

# rent_raw 컬럼 순서 (스키마와 동일)
COLUMNS = ["lawdCd", "regionName", "aptNm", "deposit", "monthlyRent", "excluUseAr",
           "floor", "dealYear", "dealMonth", "dealDay", "buildYear", "umdNm"]


class QuotaExceeded(Exception):
    pass


class AbortRun(Exception):
    """중단 신호를 받아 남은 작업을 건너뛸 때 사용 (실패 건수에는 넣지 않음)"""


def stop_run(reason):
    if not STOP_REASON:
        STOP_REASON.append(reason)
        print(f"🛑 중단 신호: {reason}")
    STOP_EVENT.set()


def get_recent_deal_ymd_list():
    curr = datetime.today()
    ymd_list = []
    for _ in range(3):
        ymd_list.append(curr.strftime("%Y%m"))
        curr = curr.replace(day=1) - timedelta(days=1)
    return sorted(set(ymd_list))


def load_sigungu_codes():
    file_path = "법정동코드 전체자료.txt"
    if not os.path.exists(file_path) and os.path.exists(f"src/{file_path}"):
        file_path = f"src/{file_path}"
    df = pd.read_csv(file_path, encoding="cp949", sep="\t", dtype=str)
    df = df[df["폐지여부"] == "존재"].copy()
    df = df[df["법정동코드"].str[5:] == "00000"]
    df = df[df["법정동코드"].str[2:5] != "000"].copy()
    df["lawd_cd"] = df["법정동코드"].str[:5]
    df["regionName"] = df["법정동명"].str.strip()
    result = df[["lawd_cd", "regionName"]].drop_duplicates("lawd_cd").reset_index(drop=True)
    print(f"✅ 시군구 코드 {len(result)}개 로드")
    return result


def create_requests_session():
    session = requests.Session()
    retry = Retry(total=2, backoff_factor=1,
                  status_forcelist=[500, 502, 503, 504], raise_on_status=False)
    adapter = HTTPAdapter(max_retries=retry)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session


def _request_page_once(session, lawd_cd, deal_ymd, page_no):
    time.sleep(0.3)
    url = (
        "https://apis.data.go.kr/1613000/RTMSDataSvcAptRent/getRTMSDataSvcAptRent"
        f"?serviceKey={API_KEY}&LAWD_CD={lawd_cd}&DEAL_YMD={deal_ymd}"
        f"&numOfRows={NUM_OF_ROWS}&pageNo={page_no}"
    )
    response = session.get(url, timeout=15)

    if response.status_code == 429 or "LIMITED_NUMBER" in response.text:
        stop_run("API 일일 한도 초과")
        raise QuotaExceeded("API 일일 한도 초과")
    if response.status_code != 200:
        raise RuntimeError(f"HTTP {response.status_code} ({lawd_cd}, {deal_ymd})")

    root = ET.fromstring(response.content)
    result_code = root.findtext(".//resultCode")
    # 이전에는 resultCode가 없는 응답(오류 안내 페이지 등)도 "0건 성공"으로 처리됐다.
    # 정상 응답은 resultCode가 00 또는 000이므로, 그 외는 모두 오류로 본다.
    if result_code not in ("00", "000"):
        raise RuntimeError(
            f"API 오류 resultCode={result_code} resultMsg={root.findtext('.//resultMsg')} "
            f"returnReasonCode={root.findtext('.//returnReasonCode')} "
            f"returnAuthMsg={root.findtext('.//returnAuthMsg')} errMsg={root.findtext('.//errMsg')} "
            f"({lawd_cd}, {deal_ymd}) 본문 앞부분: {response.text[:200]!r}"
        )
    return root


def request_page(session, lawd_cd, deal_ymd, page_no, attempts=3):
    """일시적 오류는 요청 단위로 재시도한다. 한도 초과와 중단 신호는 재시도하지 않는다."""
    last_err = None
    for attempt in range(1, attempts + 1):
        if STOP_EVENT.is_set():
            raise AbortRun(STOP_REASON[0] if STOP_REASON else "중단 신호")
        if time.monotonic() - START_TIME > MAX_RUNTIME_SEC:
            stop_run(f"수집 전체 시간 상한({MAX_RUNTIME_SEC // 60}분) 초과")
            raise AbortRun(STOP_REASON[0])
        started = time.monotonic()
        try:
            root = _request_page_once(session, lawd_cd, deal_ymd, page_no)
            took = time.monotonic() - started
            if took > SLOW_REQUEST_SEC:
                print(f"⚠️ 느린 요청 {took:.0f}초 ({lawd_cd}, {deal_ymd}, 페이지 {page_no})")
            return root
        except QuotaExceeded:
            raise
        except (RuntimeError, requests.RequestException, ET.ParseError) as e:
            last_err = e
            if attempt < attempts:
                time.sleep(2 * attempt)
    raise RuntimeError(f"{attempts}회 재시도 실패: {last_err}")


def fetch_apt_rent_data(session, lawd_cd, deal_ymd):
    records = []
    page_no = 1
    while True:
        root = request_page(session, lawd_cd, deal_ymd, page_no)
        for item in root.findall(".//item"):
            records.append({
                "lawdCd": lawd_cd,
                "aptNm": (item.findtext("aptNm") or "").strip(),
                "deposit": (item.findtext("deposit") or "").strip(),
                "monthlyRent": (item.findtext("monthlyRent") or "").strip(),
                "excluUseAr": item.findtext("excluUseAr"),
                "floor": item.findtext("floor"),
                "dealYear": item.findtext("dealYear"),
                "dealMonth": item.findtext("dealMonth"),
                "dealDay": item.findtext("dealDay"),
                "buildYear": item.findtext("buildYear"),
                "umdNm": (item.findtext("umdNm") or "").strip(),
            })
        total_count = int(root.findtext(".//totalCount") or 0)
        if page_no * NUM_OF_ROWS >= total_count:
            break
        page_no += 1
    return records


def transform(df, region_map):
    df["regionName"] = df["lawdCd"].astype(str).str.zfill(5).map(region_map)
    for col in ["deposit", "monthlyRent"]:
        df[col] = pd.to_numeric(df[col].str.replace(",", ""), errors="coerce")
    df["monthlyRent"] = df["monthlyRent"].fillna(0)  # 전세는 월세 0으로 통일
    df["excluUseAr"] = pd.to_numeric(df["excluUseAr"], errors="coerce")
    for col in ["lawdCd", "deposit", "monthlyRent", "floor",
                "dealYear", "dealMonth", "dealDay", "buildYear"]:
        df[col] = pd.to_numeric(df[col], errors="coerce").astype("Int64")
    return df[COLUMNS]


def check_row_count_drop(client, new_rows, target_ymds, min_ratio=0.9):
    """대상 연월의 기존 행 수보다 신규 행 수가 크게 적으면 적재하지 않고 중단한다."""
    ymd_list = ", ".join(target_ymds)
    sql = (f"SELECT COUNT(*) AS n FROM `{TARGET_TABLE}` "
           f"WHERE dealYear * 100 + dealMonth IN ({ymd_list})")
    existing = list(client.query(sql).result())[0].n
    print(f"대상 연월 기존 {existing:,}행 → 신규 {new_rows:,}행")
    if existing > 0 and new_rows < existing * min_ratio:
        raise SystemExit(
            f"신규 {new_rows:,}행이 기존 {existing:,}행의 {min_ratio:.0%} 미만 - 일부만 수집된 것으로 보고 적재 중단")


def setup_credentials():
    if "GCP_SA_KEY" in os.environ:
        key_file = tempfile.NamedTemporaryFile(mode="w", delete=False, suffix=".json")
        key_file.write(os.environ["GCP_SA_KEY"])
        key_file.close()
        os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = key_file.name
    else:
        key_path = os.environ.get("GOOGLE_APPLICATION_CREDENTIALS")
        if not key_path or not os.path.exists(key_path):
            raise SystemExit("GCP_SA_KEY 또는 GOOGLE_APPLICATION_CREDENTIALS(키 파일 경로) 환경 변수를 설정하세요")


def main():
    print("🚀 전월세 실거래가 증분 수집 시작")
    setup_credentials()
    client = bigquery.Client(project=PROJECT_ID)

    df_sigungu = load_sigungu_codes()
    region_map = dict(zip(df_sigungu["lawd_cd"], df_sigungu["regionName"]))
    target_ymds = get_recent_deal_ymd_list()
    tasks = [(cd, ymd) for cd in df_sigungu["lawd_cd"] for ymd in target_ymds]
    print(f"대상: {len(df_sigungu)}개 지역 × {len(target_ymds)}개월 = {len(tasks)}건 {target_ymds}")

    session = create_requests_session()
    all_data, failed = [], []

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        future_to_task = {executor.submit(fetch_apt_rent_data, session, cd, ymd): (cd, ymd)
                          for cd, ymd in tasks}
        done = 0
        for future in as_completed(future_to_task):
            done += 1
            try:
                all_data.extend(future.result())
            except AbortRun:
                pass
            except Exception as e:
                failed.append((future_to_task[future], str(e)))
                if len(failed) >= MAX_FAILURES:
                    stop_run(f"실패 {len(failed)}건 누적")
            if done % 100 == 0 or done == len(tasks):
                elapsed = (time.monotonic() - START_TIME) / 60
                print(f"진행: [{done}/{len(tasks)}] 누적 {len(all_data):,}행, 실패 {len(failed)}건, 경과 {elapsed:.1f}분")

    if STOP_REASON:
        print("❌ 실패 샘플:", failed[:5])
        raise SystemExit(f"수집 중단: {STOP_REASON[0]} - 기존 데이터 보존")
    if failed:
        print("❌ 실패 샘플:", failed[:5])
        raise SystemExit(f"수집 실패 {len(failed)}건 - 기존 데이터 보존을 위해 중단")
    if not all_data:
        raise SystemExit("수집 결과 0건 - 비정상으로 판단하여 중단")

    df = transform(pd.DataFrame(all_data), region_map)
    print(f"regionName 누락: {df['regionName'].isna().sum()}건")

    # 필드명 오류 방지: 보증금이 대부분 비어 있으면 중단
    null_ratio = df["deposit"].isna().mean()
    print(f"deposit NULL 비율: {null_ratio:.2%}")
    if null_ratio > 0.01:
        raise SystemExit("deposit 값이 비정상적으로 비어 있음 - 응답 필드명 확인 필요, 적재 중단")

    check_row_count_drop(client, len(df), target_ymds)

    job = client.load_table_from_dataframe(
        df, STAGING_TABLE,
        job_config=bigquery.LoadJobConfig(write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE),
    )
    job.result()
    print(f"📥 staging 적재 완료: {len(df):,}행")

    ymd_list = ", ".join(target_ymds)
    cols = ", ".join(COLUMNS)
    sql = f"""
    BEGIN TRANSACTION;
    DELETE FROM `{TARGET_TABLE}`
    WHERE dealYear * 100 + dealMonth IN ({ymd_list});
    INSERT INTO `{TARGET_TABLE}` ({cols})
    SELECT {cols} FROM `{STAGING_TABLE}`;
    COMMIT TRANSACTION;
    """
    client.query(sql).result()
    print(f"🎉 rent_raw 반영 완료: {len(df):,}건 (대상 연월 {target_ymds})")


if __name__ == "__main__":
    main()
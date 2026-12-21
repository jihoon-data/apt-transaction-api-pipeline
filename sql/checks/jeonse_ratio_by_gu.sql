-- ============================================================
-- 파일: sql/checks/jeonse_ratio_by_gu.sql
-- 목적: 서울 구별 전세가율 계산 (README 4번, 포트폴리오 인사이트 ①의 근거)
-- 방법: 단지·5㎡ 면적대(complex_area_key)별 전세 중앙값 ÷ 매매 중앙값 → 구별 중앙값
-- 입력: apt_dataset.lk_deals (매매는 일반 거래만)
-- 조건: 단지·면적대마다 매매·전세 각 min_n 건 이상(기본 3) / 구는 조합 30개 이상만 표시
-- 기간: end_month 까지 12개월. 기본 2026-10-01 (11월은 신고 기한 12/30 전이라 제외)
-- 실행: lk_deals 재생성 뒤, 인사이트 숫자를 바꿀 때만
-- 출력: A) 구별 조합 수·전세가율·중앙 거래가(억원)  B) 전체 조합 수  C) 가격·전세가율 순위 상관계수
-- 작성: 2026-12-21
-- ============================================================

DECLARE end_month DATE DEFAULT DATE '2026-10-01';
DECLARE min_n INT64 DEFAULT 3;
DECLARE start_month DATE DEFAULT DATE_SUB(end_month, INTERVAL 11 MONTH);

CREATE TEMP TABLE pairs AS
WITH s AS (
  SELECT sigungu, complex_area_key,
         APPROX_QUANTILES(amount, 100)[OFFSET(50)] AS sale_median,
         COUNT(*) AS sale_n
  FROM apt_dataset.lk_deals
  WHERE deal_type = '매매' AND NOT is_bulk AND sido = '서울특별시'
    AND deal_month BETWEEN start_month AND end_month
  GROUP BY 1, 2
),
j AS (
  SELECT sigungu, complex_area_key,
         APPROX_QUANTILES(amount, 100)[OFFSET(50)] AS jeonse_median,
         COUNT(*) AS jeonse_n
  FROM apt_dataset.lk_deals
  WHERE deal_type = '전세' AND sido = '서울특별시'
    AND deal_month BETWEEN start_month AND end_month
  GROUP BY 1, 2
)
SELECT sigungu, complex_area_key,
       SAFE_DIVIDE(j.jeonse_median, s.sale_median) * 100 AS ratio_pct
FROM s JOIN j USING (sigungu, complex_area_key)
WHERE s.sale_n >= min_n AND j.jeonse_n >= min_n;

-- 구별 집계 (중앙 거래가는 2025-01 ~ end_month, 대시보드 기본값과 같은 범위)
CREATE TEMP TABLE gu AS
WITH price AS (
  SELECT sigungu,
         APPROX_QUANTILES(amount, 100)[OFFSET(50)] / 10000 AS median_price_eok
  FROM apt_dataset.lk_deals
  WHERE deal_type = '매매' AND NOT is_bulk AND sido = '서울특별시'
    AND deal_month BETWEEN DATE '2025-01-01' AND end_month
  GROUP BY 1
)
SELECT p.sigungu,
       COUNT(*) AS n_pairs,
       ROUND(APPROX_QUANTILES(p.ratio_pct, 100)[OFFSET(50)], 1) AS jeonse_ratio_pct,
       ROUND(ANY_VALUE(pr.median_price_eok), 1) AS median_price_eok
FROM pairs p JOIN price pr USING (sigungu)
GROUP BY p.sigungu
HAVING COUNT(*) >= 30;

-- A) 구별 표
SELECT * FROM gu ORDER BY jeonse_ratio_pct;

-- B) 전체 조합 수
SELECT SUM(c) AS n_pairs_total, MIN(c) AS min_per_gu, MAX(c) AS max_per_gu, COUNT(*) AS n_gu
FROM (SELECT sigungu, COUNT(*) AS c FROM pairs GROUP BY 1);

-- C) 구 전체의 중앙 거래가 순위와 전세가율 순위의 스피어만 상관계수 (동률은 평균 순위)
WITH r AS (
  SELECT sigungu,
         RANK() OVER (ORDER BY median_price_eok)
           + (COUNT(*) OVER (PARTITION BY CAST(ROUND(median_price_eok * 10) AS INT64)) - 1) / 2 AS rk_price,
         RANK() OVER (ORDER BY jeonse_ratio_pct)
           + (COUNT(*) OVER (PARTITION BY CAST(ROUND(jeonse_ratio_pct * 10) AS INT64)) - 1) / 2 AS rk_ratio
  FROM gu
)
SELECT COUNT(*) AS n_gu, ROUND(CORR(rk_price, rk_ratio), 2) AS spearman
FROM r;

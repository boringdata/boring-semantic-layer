SELECT
  "t3"."region",
  "t3"."revenue",
  "t3"."revenue" / "t3"."__bsl_totals__revenue" AS "revenue_share"
FROM (
  SELECT
    "t2"."region",
    "t2"."revenue",
    SUM("t2"."revenue") OVER (ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS "__bsl_totals__revenue"
  FROM (
    SELECT
      "t1"."region",
      SUM("t1"."amount") AS "revenue"
    FROM (
      SELECT
        *
      FROM "memory"."main"."orders" AS "t0"
    ) AS "t1"
    GROUP BY
      1
  ) AS "t2"
) AS "t3"

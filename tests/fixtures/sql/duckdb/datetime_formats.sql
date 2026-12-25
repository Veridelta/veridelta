-- case: datetime_formats
-- dialect: duckdb

-- statement: probe
SELECT * FROM "shop"."orders_v1" WHERE 1 = 0

-- statement: probe
SELECT * FROM "shop"."orders_v2" WHERE 1 = 0

-- statement: unparsed source
-- columns: [["seen", "%Y-%m-%d %H:%M:%S"], ["sent", "%d/%m/%Y %H:%M %z"]]
SELECT COALESCE(SUM(CASE WHEN CAST("src"."seen" AS VARCHAR) IS NOT NULL AND (try_strptime(CAST("src"."seen" AS VARCHAR), '%Y-%m-%d %H:%M:%S') IS NULL OR regexp_matches(CAST("src"."seen" AS VARCHAR), '[ \t\n\r\f\v]$')) THEN 1 ELSE 0 END), 0) AS "_veridelta_unparsed_0", COALESCE(SUM(CASE WHEN CAST("src"."sent" AS VARCHAR) IS NOT NULL AND (try_strptime(CAST("src"."sent" AS VARCHAR), '%d/%m/%Y %H:%M %z') IS NULL OR regexp_matches(CAST("src"."sent" AS VARCHAR), '[ \t\n\r\f\v]$')) THEN 1 ELSE 0 END), 0) AS "_veridelta_unparsed_1" FROM "shop"."orders_v1" AS "src"

-- statement: duplicates source
SELECT COALESCE(SUM("_veridelta_rows"), 0) AS "_veridelta_total" FROM (SELECT COUNT(*) AS "_veridelta_rows" FROM (SELECT "src"."id" AS "id" FROM "shop"."orders_v1" AS "src") AS "_veridelta_keys" GROUP BY "id" HAVING COUNT(*) > 1) AS "_veridelta_duplicates"

-- statement: duplicates target
SELECT COALESCE(SUM("_veridelta_rows"), 0) AS "_veridelta_total" FROM (SELECT COUNT(*) AS "_veridelta_rows" FROM (SELECT "tgt"."id" AS "id" FROM "shop"."orders_v2" AS "tgt") AS "_veridelta_keys" GROUP BY "id" HAVING COUNT(*) > 1) AS "_veridelta_duplicates"

-- statement: count source
SELECT COUNT(*) AS "_veridelta_total" FROM "shop"."orders_v1"

-- statement: count target
SELECT COUNT(*) AS "_veridelta_total" FROM "shop"."orders_v2"

-- statement: changed
WITH "_src_normalized" AS (SELECT "src"."id" AS "id", try_strptime(CAST("src"."seen" AS VARCHAR), '%Y-%m-%d %H:%M:%S') AS "seen", try_strptime(CAST("src"."sent" AS VARCHAR), '%d/%m/%Y %H:%M %z') AS "sent" FROM "shop"."orders_v1" AS "src"), "_tgt_normalized" AS (SELECT "tgt"."id" AS "id", "tgt"."seen" AS "seen", "tgt"."sent" AS "sent" FROM "shop"."orders_v2" AS "tgt") SELECT "src"."id" FROM "_src_normalized" AS "src" INNER JOIN "_tgt_normalized" AS "tgt" ON "src"."id" = "tgt"."id" WHERE NOT (COALESCE("src"."seen" IS NOT DISTINCT FROM "tgt"."seen", FALSE) AND COALESCE("src"."sent" IS NOT DISTINCT FROM "tgt"."sent", FALSE))

-- statement: added
WITH "_src_normalized" AS (SELECT "src"."id" AS "id" FROM "shop"."orders_v1" AS "src"), "_tgt_normalized" AS (SELECT "tgt"."id" AS "id" FROM "shop"."orders_v2" AS "tgt") SELECT "tgt"."id" FROM "_src_normalized" AS "src" RIGHT JOIN "_tgt_normalized" AS "tgt" ON "src"."id" = "tgt"."id" WHERE "src"."id" IS NULL

-- statement: missing
WITH "_src_normalized" AS (SELECT "src"."id" AS "id" FROM "shop"."orders_v1" AS "src"), "_tgt_normalized" AS (SELECT "tgt"."id" AS "id" FROM "shop"."orders_v2" AS "tgt") SELECT "src"."id" FROM "_src_normalized" AS "src" LEFT JOIN "_tgt_normalized" AS "tgt" ON "src"."id" = "tgt"."id" WHERE "tgt"."id" IS NULL

-- statement: columns
WITH "_src_normalized" AS (SELECT "src"."id" AS "id", try_strptime(CAST("src"."seen" AS VARCHAR), '%Y-%m-%d %H:%M:%S') AS "seen", try_strptime(CAST("src"."sent" AS VARCHAR), '%d/%m/%Y %H:%M %z') AS "sent" FROM "shop"."orders_v1" AS "src"), "_tgt_normalized" AS (SELECT "tgt"."id" AS "id", "tgt"."seen" AS "seen", "tgt"."sent" AS "sent" FROM "shop"."orders_v2" AS "tgt") SELECT SUM(CASE WHEN COALESCE("src"."seen" IS NOT DISTINCT FROM "tgt"."seen", FALSE) THEN 0 ELSE 1 END) AS "seen", SUM(CASE WHEN COALESCE("src"."sent" IS NOT DISTINCT FROM "tgt"."sent", FALSE) THEN 0 ELSE 1 END) AS "sent" FROM "_src_normalized" AS "src" INNER JOIN "_tgt_normalized" AS "tgt" ON "src"."id" = "tgt"."id"

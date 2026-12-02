-- Data quality checks. Run after every load; write the results in your 7-day log.

-- 1) Every table has rows
SELECT 'dim_media' AS table_name, COUNT(*) AS row_count FROM wistia.dim_media
UNION ALL SELECT 'dim_visitor', COUNT(*) FROM wistia.dim_visitor
UNION ALL SELECT 'fact_media_engagement', COUNT(*) FROM wistia.fact_media_engagement;

-- 2) Keys are unique (expect NO rows)
SELECT media_id, visitor_id, "date", COUNT(*) AS n
FROM wistia.fact_media_engagement
GROUP BY media_id, visitor_id, "date"
HAVING COUNT(*) > 1;

-- 3) Every fact row points at a known video and visitor (expect 0)
SELECT COUNT(*) AS orphan_rows
FROM wistia.fact_media_engagement f
LEFT JOIN wistia.dim_media m ON f.media_id = m.media_id
LEFT JOIN wistia.dim_visitor v ON f.visitor_id = v.visitor_id
WHERE m.media_id IS NULL OR v.visitor_id IS NULL;

-- 4) Values are in a sensible range (expect 0)
SELECT COUNT(*) AS bad_rows
FROM wistia.fact_media_engagement
WHERE watched_percent NOT BETWEEN 0 AND 100 OR play_count < 1 OR total_watch_time_sec < 0;

-- 5) Plausibility: viewing sessions per video. Compare with the Wistia dashboard.
SELECT m.title, SUM(f.play_count) AS sessions, MIN(f."date") AS first_day, MAX(f."date") AS last_day
FROM wistia.fact_media_engagement f
JOIN wistia.dim_media m ON f.media_id = m.media_id
GROUP BY m.title;

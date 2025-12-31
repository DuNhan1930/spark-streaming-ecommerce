-- 1. Top 10 product_ids with the highest views in the current day
SELECT 
    p.product_id,
    COUNT(f.view_count) AS total_views
FROM fact_product_views f
JOIN dim_product p ON f.product_key = p.product_key
JOIN dim_date d ON f.date_key = d.date_key
WHERE d.full_date = CURRENT_DATE
GROUP BY p.product_id
ORDER BY total_views DESC
LIMIT 10;

-- 2. Top 10 countries with the highest views (FIXED: l.country -> l.country_name)
SELECT
    l.country_name AS country,
    COUNT(f.view_count) AS total_views
FROM fact_product_views f
JOIN dim_location l ON f.location_key = l.location_key
JOIN dim_date d ON f.date_key = d.date_key
WHERE d.full_date = CURRENT_DATE
GROUP BY l.country_name
ORDER BY total_views DESC
LIMIT 10;

-- 3. Top 5 referrer_url
SELECT
    r.referrer_url,
    COUNT(f.view_count) AS total_views
FROM fact_product_views f
JOIN dim_referrer r ON f.referrer_key = r.referrer_key
JOIN dim_date d ON f.date_key = d.date_key
WHERE d.full_date = CURRENT_DATE
  AND r.referrer_url IS NOT NULL
  AND r.referrer_url <> ''
GROUP BY r.referrer_url
ORDER BY total_views DESC
LIMIT 5;

-- 4. Store Views by Country (FIXED: l.country -> l.country_name)
SELECT
    s.store_id,
    COUNT(f.view_count) AS total_views
FROM fact_product_views f
JOIN dim_location l ON f.location_key = l.location_key
JOIN dim_store s ON f.store_key = s.store_key
WHERE l.country_name = 'United States' -- Change to a real country name in the data
GROUP BY s.store_id
ORDER BY total_views DESC;

-- 5. Hourly Views
SELECT
    f.view_hour,
    COUNT(f.view_count) AS hourly_views
FROM fact_product_views f
JOIN dim_date d ON f.date_key = d.date_key
WHERE d.full_date = CURRENT_DATE
GROUP BY f.view_hour
ORDER BY f.view_hour ASC;

-- 6. Browser Stats
SELECT
    dev.browser,
    COUNT(f.view_count) AS total_views
FROM fact_product_views f
JOIN dim_device dev ON f.device_key = dev.device_key
JOIN dim_date d ON f.date_key = d.date_key
WHERE d.full_date = CURRENT_DATE
GROUP BY dev.browser
ORDER BY total_views DESC;
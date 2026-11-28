-- =====================================================================
-- Queries-DW : OLAP queries Q1-Q20 for the retail DW (MySQL 8.0.12+)
-- Select your database first (USE <your_database>;) and run the whole file.
--
-- LOADED DATES (UCI Online Retail): 2010-12-01 .. 2011-12-09
--   "the loaded year"   = 2011 (2011-01-01 .. 2011-12-09). December 2010 is
--                         not part of any year-based question.
--   "latest six months" = the six most recent months present in dim_time
--                         (July 2011 .. December 2011), computed from the data.
--   Questions with no year wording (Q14, Q15, Q17, Q19) use ALL loaded dates.
-- Revenue is always the revenue stored on the fact (quantity * unit price).
-- Growth / volatility % = (current - previous) / previous * 100; the first
-- period has no previous value, so it is NULL.
-- =====================================================================


-- ---------------------------------------------------------------------
-- Q1. Top 5 products by revenue on weekdays and on weekends, with monthly
--     drill-down. Year loaded = 2011 (2011-01-01 .. 2011-12-09).
--     OLAP: slice year = 2011, dice by day_type, drill-down year -> month.
-- ---------------------------------------------------------------------
WITH product_totals AS (
    SELECT t.day_type, p.product_key, p.product_id, p.product_name,
           SUM(f.revenue) AS total_revenue
    FROM fact_sales f
    JOIN dim_time    t ON t.time_key    = f.time_key
    JOIN dim_product p ON p.product_key = f.product_key
    WHERE t.year_num = 2011
    GROUP BY t.day_type, p.product_key, p.product_id, p.product_name
),
ranked AS (
    SELECT pt.*,
           ROW_NUMBER() OVER (PARTITION BY day_type
                              ORDER BY total_revenue DESC, product_id) AS rnk
    FROM product_totals pt
)
SELECT r.day_type, r.rnk AS product_rank, r.product_id, r.product_name,
       t.month_num, SUM(f.revenue) AS monthly_revenue
FROM ranked r
JOIN fact_sales f ON f.product_key = r.product_key
JOIN dim_time   t ON t.time_key = f.time_key
                 AND t.day_type = r.day_type
                 AND t.year_num = 2011
WHERE r.rnk <= 5
GROUP BY r.day_type, r.rnk, r.product_id, r.product_name, t.month_num
ORDER BY r.day_type, r.rnk, t.month_num;


-- ---------------------------------------------------------------------
-- Q2. Total purchase amount by gender and age group, detailed by city
--     category. All loaded dates. OLAP: dice on three customer attributes.
-- ---------------------------------------------------------------------
SELECT c.gender, c.age_group, c.city_category,
       SUM(f.revenue) AS total_purchase_amount
FROM fact_sales f
JOIN dim_customer c ON c.customer_key = f.customer_key
GROUP BY c.gender, c.age_group, c.city_category
ORDER BY c.gender, c.age_group, c.city_category;


-- ---------------------------------------------------------------------
-- Q3. Total sales of each product category by customer occupation.
--     All loaded dates.
-- ---------------------------------------------------------------------
SELECT p.product_category, c.occupation, SUM(f.revenue) AS total_sales
FROM fact_sales f
JOIN dim_product  p ON p.product_key  = f.product_key
JOIN dim_customer c ON c.customer_key = f.customer_key
GROUP BY p.product_category, c.occupation
ORDER BY p.product_category, c.occupation;


-- ---------------------------------------------------------------------
-- Q4. Total purchases by gender and age group, quarterly trend.
--     Year loaded = 2011 (quarters 1-4 of 2011).
--     OLAP: slice year = 2011, drill-down year -> quarter.
-- ---------------------------------------------------------------------
SELECT c.gender, c.age_group, t.quarter_num,
       SUM(f.revenue) AS total_purchase_amount
FROM fact_sales f
JOIN dim_customer c ON c.customer_key = f.customer_key
JOIN dim_time     t ON t.time_key     = f.time_key
WHERE t.year_num = 2011
GROUP BY c.gender, c.age_group, t.quarter_num
ORDER BY c.gender, c.age_group, t.quarter_num;


-- ---------------------------------------------------------------------
-- Q5. Top 5 occupations by sales within each product category.
--     All loaded dates.
-- ---------------------------------------------------------------------
WITH sales AS (
    SELECT p.product_category, c.occupation, SUM(f.revenue) AS total_sales
    FROM fact_sales f
    JOIN dim_product  p ON p.product_key  = f.product_key
    JOIN dim_customer c ON c.customer_key = f.customer_key
    GROUP BY p.product_category, c.occupation
),
ranked AS (
    SELECT s.*,
           ROW_NUMBER() OVER (PARTITION BY product_category
                              ORDER BY total_sales DESC, occupation) AS occupation_rank
    FROM sales s
)
SELECT product_category, occupation_rank, occupation, total_sales
FROM ranked
WHERE occupation_rank <= 5
ORDER BY product_category, occupation_rank;


-- ---------------------------------------------------------------------
-- Q6. City category performance by marital status, monthly, over the
--     latest six months present in the DW (July 2011 .. December 2011).
--     OLAP: slice on the latest six months, drill-down to month.
-- ---------------------------------------------------------------------
WITH latest AS (
    SELECT MAX(year_num * 12 + month_num) AS last_month FROM dim_time
)
SELECT c.city_category, c.marital_status, t.year_num, t.month_num,
       SUM(f.revenue) AS total_purchase_amount
FROM fact_sales f
JOIN dim_customer c ON c.customer_key = f.customer_key
JOIN dim_time     t ON t.time_key     = f.time_key
CROSS JOIN latest l
WHERE t.year_num * 12 + t.month_num > l.last_month - 6
GROUP BY c.city_category, c.marital_status, t.year_num, t.month_num
ORDER BY c.city_category, c.marital_status, t.year_num, t.month_num;


-- ---------------------------------------------------------------------
-- Q7. Average purchase amount by years stayed in the current city and
--     gender. "Purchase amount" = revenue of one fact row (one product
--     line in a cart). All loaded dates.
-- ---------------------------------------------------------------------
SELECT c.stay_in_current_city_years, c.gender,
       ROUND(AVG(f.revenue), 2) AS avg_purchase_amount,
       COUNT(*)                 AS fact_rows
FROM fact_sales f
JOIN dim_customer c ON c.customer_key = f.customer_key
GROUP BY c.stay_in_current_city_years, c.gender
ORDER BY c.stay_in_current_city_years, c.gender;


-- ---------------------------------------------------------------------
-- Q8. Cities (city categories A, B, C) ranked by revenue inside each
--     product category. All loaded dates.
-- ---------------------------------------------------------------------
WITH sales AS (
    SELECT p.product_category, c.city_category, SUM(f.revenue) AS total_revenue
    FROM fact_sales f
    JOIN dim_product  p ON p.product_key  = f.product_key
    JOIN dim_customer c ON c.customer_key = f.customer_key
    GROUP BY p.product_category, c.city_category
)
SELECT product_category, city_category, total_revenue,
       RANK() OVER (PARTITION BY product_category
                    ORDER BY total_revenue DESC) AS city_rank
FROM sales
ORDER BY product_category, city_rank, city_category;


-- ---------------------------------------------------------------------
-- Q9. Month-over-month sales growth (%) by product category.
--     Year loaded = 2011; January 2011 has no previous month (NULL).
--     OLAP: slice year = 2011, drill-down year -> month.
-- ---------------------------------------------------------------------
WITH monthly AS (
    SELECT p.product_category, t.month_num, SUM(f.revenue) AS revenue
    FROM fact_sales f
    JOIN dim_product p ON p.product_key = f.product_key
    JOIN dim_time    t ON t.time_key    = f.time_key
    WHERE t.year_num = 2011
    GROUP BY p.product_category, t.month_num
),
with_prev AS (
    SELECT m.*,
           LAG(revenue) OVER (PARTITION BY product_category
                              ORDER BY month_num) AS prev_revenue
    FROM monthly m
)
SELECT product_category, month_num, revenue, prev_revenue,
       ROUND((revenue - prev_revenue) / NULLIF(prev_revenue, 0) * 100, 2) AS growth_pct
FROM with_prev
ORDER BY product_category, month_num;


-- ---------------------------------------------------------------------
-- Q10. Weekend vs weekday sales by age group. Year loaded = 2011.
--     OLAP: slice year = 2011, dice by day_type (pivoted into columns).
-- ---------------------------------------------------------------------
SELECT c.age_group,
       SUM(CASE WHEN t.day_type = 'Weekday' THEN f.revenue ELSE 0 END) AS weekday_sales,
       SUM(CASE WHEN t.day_type = 'Weekend' THEN f.revenue ELSE 0 END) AS weekend_sales,
       SUM(f.revenue) AS total_sales
FROM fact_sales f
JOIN dim_customer c ON c.customer_key = f.customer_key
JOIN dim_time     t ON t.time_key     = f.time_key
WHERE t.year_num = 2011
GROUP BY c.age_group
ORDER BY c.age_group;


-- ---------------------------------------------------------------------
-- Q11. Top 5 products by revenue for every month, separately for weekdays
--      and weekends. Year loaded = 2011.
--      OLAP: slice year = 2011, drill-down to month, dice by day_type.
-- ---------------------------------------------------------------------
WITH monthly_product AS (
    SELECT t.month_num, t.day_type, p.product_id, p.product_name,
           SUM(f.revenue) AS revenue
    FROM fact_sales f
    JOIN dim_time    t ON t.time_key    = f.time_key
    JOIN dim_product p ON p.product_key = f.product_key
    WHERE t.year_num = 2011
    GROUP BY t.month_num, t.day_type, p.product_id, p.product_name
),
ranked AS (
    SELECT mp.*,
           ROW_NUMBER() OVER (PARTITION BY month_num, day_type
                              ORDER BY revenue DESC, product_id) AS rnk
    FROM monthly_product mp
)
SELECT month_num, day_type, rnk AS product_rank, product_id, product_name, revenue
FROM ranked
WHERE rnk <= 5
ORDER BY month_num, day_type, rnk;


-- ---------------------------------------------------------------------
-- Q12. Quarterly revenue growth (%) per store. Year loaded = 2011;
--      quarter 1 of 2011 has no previous quarter (NULL).
-- ---------------------------------------------------------------------
WITH quarterly AS (
    SELECT s.store_name, t.quarter_num, SUM(f.revenue) AS revenue
    FROM fact_sales f
    JOIN dim_store s ON s.store_key = f.store_key
    JOIN dim_time  t ON t.time_key  = f.time_key
    WHERE t.year_num = 2011
    GROUP BY s.store_name, t.quarter_num
),
with_prev AS (
    SELECT q.*,
           LAG(revenue) OVER (PARTITION BY store_name ORDER BY quarter_num) AS prev_revenue
    FROM quarterly q
)
SELECT store_name, quarter_num, revenue, prev_revenue,
       ROUND((revenue - prev_revenue) / NULLIF(prev_revenue, 0) * 100, 2) AS growth_pct
FROM with_prev
ORDER BY store_name, quarter_num;


-- ---------------------------------------------------------------------
-- Q13. Supplier sales contribution by store and product name.
--      Grouped by store, then supplier, then product name. All loaded dates.
--      pct_of_store         = product revenue / store revenue
--      supplier_pct_of_store = supplier revenue / store revenue
-- ---------------------------------------------------------------------
WITH sales AS (
    SELECT s.store_name, su.supplier_name, p.product_name,
           SUM(f.revenue) AS revenue
    FROM fact_sales f
    JOIN dim_store    s  ON s.store_key     = f.store_key
    JOIN dim_supplier su ON su.supplier_key = f.supplier_key
    JOIN dim_product  p  ON p.product_key   = f.product_key
    GROUP BY s.store_name, su.supplier_name, p.product_name
)
SELECT store_name, supplier_name, product_name, revenue,
       ROUND(revenue / SUM(revenue) OVER (PARTITION BY store_name) * 100, 4) AS pct_of_store,
       ROUND(SUM(revenue) OVER (PARTITION BY store_name, supplier_name)
             / SUM(revenue) OVER (PARTITION BY store_name) * 100, 2) AS supplier_pct_of_store
FROM sales
ORDER BY store_name, supplier_name, product_name;


-- ---------------------------------------------------------------------
-- Q14. Seasonal analysis: total sales of each product by season.
--      All loaded dates (Winter = Dec 2010, Jan-Feb 2011, Dec 2011).
--      OLAP: drill-down product -> season (pivoted into columns).
-- ---------------------------------------------------------------------
SELECT p.product_id, p.product_name,
       SUM(CASE WHEN t.season = 'Spring' THEN f.revenue ELSE 0 END) AS spring_sales,
       SUM(CASE WHEN t.season = 'Summer' THEN f.revenue ELSE 0 END) AS summer_sales,
       SUM(CASE WHEN t.season = 'Fall'   THEN f.revenue ELSE 0 END) AS fall_sales,
       SUM(CASE WHEN t.season = 'Winter' THEN f.revenue ELSE 0 END) AS winter_sales,
       SUM(f.revenue) AS total_sales
FROM fact_sales f
JOIN dim_product p ON p.product_key = f.product_key
JOIN dim_time    t ON t.time_key    = f.time_key
GROUP BY p.product_id, p.product_name
ORDER BY total_sales DESC, p.product_id;


-- ---------------------------------------------------------------------
-- Q15. Month-to-month revenue volatility (% change) for every store and
--      supplier pair. All loaded months (Dec 2010 .. Dec 2011); the first
--      month of each pair has no previous month (NULL).
-- ---------------------------------------------------------------------
WITH monthly AS (
    SELECT s.store_name, su.supplier_name, t.year_num, t.month_num,
           SUM(f.revenue) AS revenue
    FROM fact_sales f
    JOIN dim_store    s  ON s.store_key     = f.store_key
    JOIN dim_supplier su ON su.supplier_key = f.supplier_key
    JOIN dim_time     t  ON t.time_key      = f.time_key
    GROUP BY s.store_name, su.supplier_name, t.year_num, t.month_num
),
with_prev AS (
    SELECT m.*,
           LAG(revenue) OVER (PARTITION BY store_name, supplier_name
                              ORDER BY year_num, month_num) AS prev_revenue
    FROM monthly m
)
SELECT store_name, supplier_name, year_num, month_num, revenue, prev_revenue,
       ROUND((revenue - prev_revenue) / NULLIF(prev_revenue, 0) * 100, 2) AS volatility_pct
FROM with_prev
ORDER BY store_name, supplier_name, year_num, month_num;


-- ---------------------------------------------------------------------
-- Q16. Top 5 product pairs bought together. A cart = one transaction_id.
--      Each (cart, product) is counted once, so every pair is counted at
--      most once per cart (distinct carts, not repeated pairs). All dates.
-- ---------------------------------------------------------------------
WITH cart_items AS (
    SELECT DISTINCT transaction_id, product_key FROM fact_sales
)
SELECT p1.product_id   AS product_1_id, p1.product_name AS product_1_name,
       p2.product_id   AS product_2_id, p2.product_name AS product_2_name,
       COUNT(*)        AS carts_together
FROM cart_items a
JOIN cart_items b  ON b.transaction_id = a.transaction_id
                  AND b.product_key    > a.product_key
JOIN dim_product p1 ON p1.product_key = a.product_key
JOIN dim_product p2 ON p2.product_key = b.product_key
GROUP BY p1.product_id, p1.product_name, p2.product_id, p2.product_name
ORDER BY carts_together DESC, product_1_id, product_2_id
LIMIT 5;


-- ---------------------------------------------------------------------
-- Q17. Yearly revenue by store, supplier and product with ROLLUP.
--      Per year: product rows, supplier subtotals, store subtotals, the
--      year subtotal, and the grand total. All loaded dates (2010, 2011).
--      A NULL in a grouping column marks the level that was rolled up.
-- ---------------------------------------------------------------------
WITH rolled AS (
    SELECT t.year_num, s.store_name, su.supplier_name, p.product_name,
           SUM(f.revenue) AS revenue
    FROM fact_sales f
    JOIN dim_time     t  ON t.time_key      = f.time_key
    JOIN dim_store    s  ON s.store_key     = f.store_key
    JOIN dim_supplier su ON su.supplier_key = f.supplier_key
    JOIN dim_product  p  ON p.product_key   = f.product_key
    GROUP BY t.year_num, s.store_name, su.supplier_name, p.product_name WITH ROLLUP
)
SELECT year_num, store_name, supplier_name, product_name, revenue,
       CASE WHEN year_num      IS NULL THEN 'Grand total'
            WHEN store_name    IS NULL THEN 'Year subtotal'
            WHEN supplier_name IS NULL THEN 'Store subtotal'
            WHEN product_name  IS NULL THEN 'Supplier subtotal'
            ELSE 'Product' END AS row_level
FROM rolled
ORDER BY year_num IS NULL, year_num,
         store_name IS NULL, store_name,
         supplier_name IS NULL, supplier_name,
         product_name IS NULL, product_name;


-- ---------------------------------------------------------------------
-- Q18. Quantity and revenue per product for the two halves of the year
--      and the full year. Year loaded = 2011 (H1 = Jan-Jun 2011,
--      H2 = Jul 2011 .. 2011-12-09).
-- ---------------------------------------------------------------------
SELECT p.product_id, p.product_name,
       SUM(CASE WHEN t.half_year = 1 THEN f.quantity ELSE 0 END) AS qty_first_half,
       SUM(CASE WHEN t.half_year = 1 THEN f.revenue  ELSE 0 END) AS revenue_first_half,
       SUM(CASE WHEN t.half_year = 2 THEN f.quantity ELSE 0 END) AS qty_second_half,
       SUM(CASE WHEN t.half_year = 2 THEN f.revenue  ELSE 0 END) AS revenue_second_half,
       SUM(f.quantity) AS qty_full_year,
       SUM(f.revenue)  AS revenue_full_year
FROM fact_sales f
JOIN dim_product p ON p.product_key = f.product_key
JOIN dim_time    t ON t.time_key    = f.time_key
WHERE t.year_num = 2011
GROUP BY p.product_id, p.product_name
ORDER BY revenue_full_year DESC, p.product_id;


-- ---------------------------------------------------------------------
-- Q19. High revenue spikes: days on which a product's revenue is more
--      than twice its own average daily revenue. The average is taken over
--      the days on which that product had sales. All loaded dates.
-- ---------------------------------------------------------------------
WITH daily AS (
    SELECT p.product_key, p.product_id, p.product_name, t.full_date,
           SUM(f.revenue) AS daily_revenue
    FROM fact_sales f
    JOIN dim_product p ON p.product_key = f.product_key
    JOIN dim_time    t ON t.time_key    = f.time_key
    GROUP BY p.product_key, p.product_id, p.product_name, t.full_date
),
with_avg AS (
    SELECT d.*,
           AVG(daily_revenue) OVER (PARTITION BY product_key) AS avg_daily_revenue
    FROM daily d
)
SELECT product_id, product_name, full_date, daily_revenue,
       ROUND(avg_daily_revenue, 2) AS avg_daily_revenue,
       ROUND(daily_revenue / avg_daily_revenue, 2) AS times_average
FROM with_avg
WHERE daily_revenue > 2 * avg_daily_revenue
ORDER BY times_average DESC, product_id, full_date;


-- ---------------------------------------------------------------------
-- Q20. View STORE_QUARTERLY_SALES: total quarterly sales by store.
--      (Quarter + year, because the loaded dates cover 2010 and 2011.)
-- ---------------------------------------------------------------------
DROP VIEW IF EXISTS STORE_QUARTERLY_SALES;

CREATE VIEW STORE_QUARTERLY_SALES AS
SELECT s.store_id, s.store_name, t.year_num, t.quarter_num,
       SUM(f.revenue) AS total_sales
FROM fact_sales f
JOIN dim_store s ON s.store_key = f.store_key
JOIN dim_time  t ON t.time_key  = f.time_key
GROUP BY s.store_id, s.store_name, t.year_num, t.quarter_num;

-- MySQL does not keep ORDER BY inside CREATE VIEW: the ordering is on this SELECT.
SELECT * FROM STORE_QUARTERLY_SALES
ORDER BY store_name, year_num, quarter_num;

-- MySQL has no materialized views. This snapshot table emulates one: it
-- stores the view's result and is refreshed by re-running these two statements.
DROP TABLE IF EXISTS mv_store_quarterly_sales;
CREATE TABLE mv_store_quarterly_sales AS
SELECT * FROM STORE_QUARTERLY_SALES;

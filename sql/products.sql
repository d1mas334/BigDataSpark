WITH totals AS (
    SELECT IF(grouping(product_category) = 1, 'product', 'category') AS grain,
           product_name, product_brand, product_category,
           count(*) AS orders, sum(sale_quantity) AS units, sum(sale_total_price) AS revenue,
           -- Keep guard digits in Spark AVG to avoid double rounding at 5 and 4 decimals.
           round(avg(CAST(product_rating AS decimal(18,9))), 4) AS avg_rating,
           sum(product_reviews) AS reviews
    FROM sales
    GROUP BY GROUPING SETS ((product_name, product_brand), (product_category))
)
SELECT *, CASE WHEN grain = 'product' THEN
    row_number() OVER (PARTITION BY grain ORDER BY units DESC, product_name, product_brand)
    END AS sales_rank
FROM totals

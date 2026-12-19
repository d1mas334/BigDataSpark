WITH totals AS (
    SELECT IF(grouping(sale_month) = 1, 'year', 'month') AS grain, sale_year, sale_month,
           count(*) AS orders, sum(sale_quantity) AS units, sum(sale_total_price) AS revenue,
           round(avg(sale_total_price), 2) AS avg_order
    FROM sales
    GROUP BY GROUPING SETS ((sale_year, sale_month), (sale_year))
), comparison AS (
    SELECT *, lag(revenue) OVER (PARTITION BY grain ORDER BY sale_year, sale_month)
              AS previous_revenue
    FROM totals
)
SELECT *, revenue - previous_revenue AS revenue_change,
       round(100 * (revenue - previous_revenue) / nullif(previous_revenue, 0), 2) AS growth_pct
FROM comparison

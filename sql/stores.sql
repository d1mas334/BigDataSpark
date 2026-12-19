WITH totals AS (
    SELECT CASE WHEN grouping(store_name) = 0 THEN 'store'
                WHEN grouping(store_city) = 0 THEN 'city' ELSE 'country' END AS grain,
           store_name, store_country, store_city,
           count(*) AS orders, sum(sale_quantity) AS units, sum(sale_total_price) AS revenue,
           round(avg(sale_total_price), 2) AS avg_order
    FROM sales
    GROUP BY GROUPING SETS ((store_name), (store_country, store_city), (store_country))
)
SELECT *, CASE WHEN grain = 'store' THEN
    row_number() OVER (PARTITION BY grain ORDER BY revenue DESC, store_name)
    END AS revenue_rank
FROM totals

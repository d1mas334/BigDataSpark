WITH totals AS (
    SELECT IF(grouping(supplier_name) = 1, 'country', 'supplier') AS grain,
           supplier_name, supplier_country,
           count(*) AS orders, sum(sale_quantity) AS units, sum(sale_total_price) AS revenue,
           round(avg(product_price), 2) AS avg_price
    FROM sales
    GROUP BY GROUPING SETS ((supplier_name), (supplier_country))
)
SELECT *, CASE WHEN grain = 'supplier' THEN
    row_number() OVER (PARTITION BY grain ORDER BY revenue DESC, supplier_name)
    END AS revenue_rank
FROM totals

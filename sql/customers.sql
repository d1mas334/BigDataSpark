WITH totals AS (
    SELECT IF(grouping(customer_email) = 1, 'country', 'customer') AS grain,
           customer_email, customer_first_name, customer_last_name, customer_country,
           count(DISTINCT customer_email) AS customer_count,
           count(*) AS orders, sum(sale_quantity) AS units, sum(sale_total_price) AS revenue,
           round(avg(sale_total_price), 2) AS avg_order
    FROM sales
    GROUP BY GROUPING SETS (
        (customer_email, customer_first_name, customer_last_name, customer_country),
        (customer_country)
    )
)
SELECT *, CASE WHEN grain = 'customer' THEN
    row_number() OVER (PARTITION BY grain ORDER BY revenue DESC, customer_email)
    END AS revenue_rank
FROM totals

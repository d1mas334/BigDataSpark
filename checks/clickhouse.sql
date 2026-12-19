USE sales;
-- 1
SELECT product_name, product_brand, units FROM products WHERE sales_rank <= 10 ORDER BY sales_rank;
SELECT product_category, revenue FROM products WHERE grain='category' ORDER BY revenue DESC;
SELECT product_name, product_brand, avg_rating, reviews FROM products WHERE grain='product' ORDER BY sales_rank;
-- 2
SELECT customer_email, revenue FROM customers WHERE revenue_rank <= 10 ORDER BY revenue_rank;
SELECT customer_country, customer_count FROM customers WHERE grain='country' ORDER BY customer_count DESC;
SELECT customer_email, avg_order FROM customers WHERE grain='customer' ORDER BY revenue_rank;
-- 3
SELECT grain, sale_year, sale_month, orders, units, revenue FROM periods ORDER BY grain, row_id;
SELECT grain, sale_year, sale_month, previous_revenue, revenue_change, growth_pct FROM periods ORDER BY grain, row_id;
SELECT sale_year, sale_month, avg_order FROM periods WHERE grain='month' ORDER BY row_id;
-- 4
SELECT store_name, revenue FROM stores WHERE revenue_rank <= 5 ORDER BY revenue_rank;
SELECT grain, store_country, store_city, orders, units, revenue FROM stores WHERE grain IN ('country','city') ORDER BY grain, revenue DESC;
SELECT store_name, avg_order FROM stores WHERE grain='store' ORDER BY revenue_rank;
-- 5
SELECT supplier_name, revenue FROM suppliers WHERE revenue_rank <= 5 ORDER BY revenue_rank;
SELECT supplier_name, avg_price FROM suppliers WHERE grain='supplier' ORDER BY revenue_rank;
SELECT supplier_country, orders, units, revenue FROM suppliers WHERE grain='country' ORDER BY revenue DESC;
-- 6
SELECT product_name, product_brand, avg_rating, best_rank, worst_rank FROM quality WHERE best_rank=1 OR worst_rank=1;
SELECT DISTINCT rating_units_corr FROM quality;
SELECT product_name, product_brand, reviews FROM quality WHERE review_rank=1;

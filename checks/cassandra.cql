USE sales;
SELECT product_name, product_brand, units FROM products WHERE grain='product' LIMIT 10;
SELECT customer_email, revenue FROM customers WHERE grain='customer' LIMIT 10;
SELECT sale_year, sale_month, revenue, growth_pct FROM periods WHERE grain='month';
SELECT store_name, revenue FROM stores WHERE grain='store' LIMIT 5;
SELECT supplier_name, revenue FROM suppliers WHERE grain='supplier' LIMIT 5;
SELECT product_name, product_brand, avg_rating, rating_units_corr FROM quality WHERE grain='product' LIMIT 3;

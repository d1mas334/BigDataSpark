SELECT source_file, count(*) AS rows, count(DISTINCT id) AS ids
FROM mock_data GROUP BY source_file ORDER BY source_file;
SELECT count(*) AS rows, count(DISTINCT id) AS ids,
       count(DISTINCT customer_email) AS customers,
       count(DISTINCT product_name) AS names,
       count(DISTINCT (product_name, product_brand)) AS products,
       min(sale_date) AS first_sale, max(sale_date) AS last_sale,
       count(*) FILTER (WHERE product_price * sale_quantity <> sale_total_price) AS price_mismatches
FROM mock_data;
SELECT p.product_name, p.product_brand, sum(f.sale_quantity) AS units, sum(f.sale_total_price) AS revenue
FROM star.fact_sales f JOIN star.dim_product p USING (product_key)
GROUP BY p.product_name, p.product_brand ORDER BY units DESC LIMIT 10;
SELECT count(*) AS orders, sum(sale_quantity) AS units, sum(sale_total_price) AS revenue
FROM star.fact_sales;

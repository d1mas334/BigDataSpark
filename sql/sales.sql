-- Spark SQL. Only the PostgreSQL star is registered as input to this job.
SELECT f.sale_key, f.sale_quantity, f.sale_total_price, f.product_price,
       f.product_rating, f.product_reviews, p.product_name, p.product_brand,
       v.product_category, c.customer_email, c.customer_first_name, c.customer_last_name,
       c.customer_country, d.sale_year, d.sale_month, s.store_name, s.store_country,
       s.store_city, u.supplier_name, u.supplier_country
FROM fact_sales f
JOIN dim_product p USING (product_key)
JOIN dim_variant v USING (variant_key)
JOIN dim_customer c USING (customer_key)
JOIN dim_date d USING (date_key)
JOIN dim_store s USING (store_key)
JOIN dim_supplier u USING (supplier_key)

-- Compare both directions, including duplicate rows, before publishing.
DO $$
BEGIN
    IF EXISTS (
        WITH reconstructed AS (
            SELECT source_file, source_id, customer_email, seller_email, store_email,
                   supplier_email, product_name, product_brand, product_category, sale_date,
                   sale_quantity, sale_total_price, product_price, product_rating, product_reviews
            FROM star.fact_sales
            JOIN star.dim_customer USING (customer_key)
            JOIN star.dim_seller USING (seller_key)
            JOIN star.dim_store USING (store_key)
            JOIN star.dim_supplier USING (supplier_key)
            JOIN star.dim_product USING (product_key)
            JOIN star.dim_variant USING (variant_key)
            JOIN star.dim_date USING (date_key)
        ), original AS (
            SELECT source_file, id, customer_email, seller_email, store_email,
                   supplier_email, product_name, product_brand, product_category, sale_date,
                   sale_quantity, sale_total_price, product_price, product_rating, product_reviews
            FROM public.mock_data
        )
        (TABLE original EXCEPT ALL TABLE reconstructed)
        UNION ALL
        (TABLE reconstructed EXCEPT ALL TABLE original)
    ) THEN
        RAISE EXCEPTION 'Star does not match the source';
    END IF;
END $$;
SELECT count(*) AS orders, sum(sale_quantity) AS units, sum(sale_total_price) AS revenue
FROM star.fact_sales;

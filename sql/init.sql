-- The ten files are mounted read-only. CSV fields can contain quoted newlines.
BEGIN;
SET LOCAL datestyle = 'ISO, MDY';
CREATE TEMP TABLE batch (
    id integer PRIMARY KEY,
    customer_first_name text, customer_last_name text, customer_age integer,
    customer_email text NOT NULL, customer_country text, customer_postal_code text,
    customer_pet_type text, customer_pet_name text, customer_pet_breed text,
    seller_first_name text, seller_last_name text, seller_email text NOT NULL,
    seller_country text, seller_postal_code text,
    product_name text NOT NULL, product_category text, product_price numeric(12,2),
    product_quantity integer, sale_date date NOT NULL,
    sale_customer_id integer, sale_seller_id integer, sale_product_id integer,
    sale_quantity integer NOT NULL, sale_total_price numeric(12,2) NOT NULL,
    store_name text, store_location text, store_city text, store_state text,
    store_country text, store_phone text, store_email text NOT NULL,
    pet_category text, product_weight numeric(10,2), product_color text,
    product_size text, product_brand text NOT NULL, product_material text,
    product_description text, product_rating numeric(3,1), product_reviews integer,
    product_release_date date, product_expiry_date date,
    supplier_name text, supplier_contact text, supplier_email text NOT NULL,
    supplier_phone text, supplier_address text, supplier_city text, supplier_country text
) ON COMMIT DROP;

CREATE TABLE mock_data (
    source_file text NOT NULL,
    LIKE batch,
    PRIMARY KEY (source_file, id)
);
DO $$
DECLARE
    filename text;
BEGIN
    FOR i IN 0..9 LOOP
        filename := 'MOCK_DATA' || CASE WHEN i = 0 THEN '' ELSE format(' (%s)', i) END || '.csv';
        TRUNCATE batch;
        EXECUTE format('COPY batch FROM %L WITH (FORMAT csv, HEADER MATCH, ENCODING ''UTF8'')', '/data/' || filename);
        IF (SELECT count(*) FROM batch) <> 1000 THEN
            RAISE EXCEPTION 'Expected 1000 rows in %', filename;
        END IF;
        INSERT INTO mock_data SELECT filename, b.* FROM batch b;
    END LOOP;
END $$;
COMMIT;

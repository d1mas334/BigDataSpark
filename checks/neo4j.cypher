MATCH (p:products) WHERE p.sales_rank <= 10 RETURN p.product_name, p.product_brand, p.units ORDER BY p.sales_rank;
MATCH (c:customers) WHERE c.revenue_rank <= 10 RETURN c.customer_email, c.revenue ORDER BY c.revenue_rank;
MATCH (t:periods {grain:'month'}) RETURN t.sale_year, t.sale_month, t.revenue, t.growth_pct ORDER BY t.row_id;
MATCH (s:stores) WHERE s.revenue_rank <= 5 RETURN s.store_name, s.revenue ORDER BY s.revenue_rank;
MATCH (s:suppliers) WHERE s.revenue_rank <= 5 RETURN s.supplier_name, s.revenue ORDER BY s.revenue_rank;
MATCH (p:products)-[:HAS_QUALITY]->(q:quality) WHERE q.review_rank=1 RETURN p.product_name, p.product_brand, q.reviews, q.rating_units_corr;
MATCH (:products)-[:HAS_QUALITY]->(:quality) RETURN count(*) AS links;

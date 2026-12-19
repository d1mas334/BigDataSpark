SELECT grain, product_name, product_brand, avg_rating, reviews, units,
       dense_rank() OVER (ORDER BY avg_rating DESC) AS best_rank,
       dense_rank() OVER (ORDER BY avg_rating ASC) AS worst_rank,
       dense_rank() OVER (ORDER BY reviews DESC) AS review_rank,
       round(corr(avg_rating, units) OVER (), 8) AS rating_units_corr
FROM products
WHERE grain = 'product'

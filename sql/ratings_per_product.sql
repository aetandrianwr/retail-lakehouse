-- Count only matched rating rows; unrated products keep count 0 and NULL average.
SELECT p.productcode, p.productname, AVG(r.productrating) AS avg_rating,
       COUNT(r.productrating) AS review_count
FROM {curated}.products p
LEFT JOIN {curated}.ratings r ON p.productcode = r.productcode
GROUP BY p.productcode, p.productname

-- Total ordered merchandise value, regardless of fulfillment status; not recognized revenue.
SELECT year(o.orderdate) AS sales_year, month(o.orderdate) AS sales_month,
       SUM(od.quantityordered * od.priceeach) AS sales_total
FROM {curated}.orders o
JOIN {curated}.orderdetails od ON o.ordernumber = od.ordernumber
GROUP BY year(o.orderdate), month(o.orderdate)

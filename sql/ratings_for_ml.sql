SELECT customernumber, city, state, postalcode, country, creditlimit,
       productcode, productline, productscale, quantityinstock, buyprice, msrp,
       productrating, CAST(process_ts AS VARCHAR) AS process_ts
FROM {curated}.ratings_for_ml

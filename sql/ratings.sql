SELECT customernumber, productcode, productrating, CAST(ingest_ts AS VARCHAR) AS ingest_ts, ratingtimestamp
FROM {curated}.ratings

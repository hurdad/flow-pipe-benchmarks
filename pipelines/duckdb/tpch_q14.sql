COPY (
  SELECT
    100.00 * sum(CASE WHEN p_type LIKE 'PROMO%'
                      THEN l_extendedprice * (1 - l_discount)
                      ELSE 0 END)
      / sum(l_extendedprice * (1 - l_discount)) AS promo_revenue
  FROM read_parquet('${lineitem}') AS lineitem
  JOIN read_parquet('${part}') AS part ON l_partkey = p_partkey
  WHERE l_shipdate >= DATE '1995-09-01'
    AND l_shipdate < DATE '1995-10-01'
) TO '${output}' (FORMAT csv, HEADER true);

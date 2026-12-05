-- params: $1 = first ship DATE (inclusive), $2 = end ship DATE (exclusive),
--         $3, $4 = discount range DECIMAL(15,2) (inclusive), $5 = quantity bound DECIMAL(15,2) (exclusive)
SELECT sum(l_extendedprice * l_discount) AS revenue
FROM lineitem
WHERE l_shipdate >= CAST($1 AS DATE)
  AND l_shipdate < CAST($2 AS DATE)
  AND l_discount BETWEEN CAST($3 AS DECIMAL(15,2)) AND CAST($4 AS DECIMAL(15,2))
  AND l_quantity < CAST($5 AS DECIMAL(15,2));

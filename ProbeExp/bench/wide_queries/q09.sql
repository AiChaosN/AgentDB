SELECT n_name AS nation, extract(year FROM o_orderdate) AS o_year,
       sum(l_extendedprice * (1 - l_discount) - ps_supplycost * l_quantity) AS sum_profit
FROM wide WHERE p_name LIKE '%green%' GROUP BY nation, o_year ORDER BY nation, o_year DESC;

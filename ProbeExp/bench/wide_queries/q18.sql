SELECT c_name, o_custkey, l_orderkey, o_orderdate, o_totalprice, sum(l_quantity)
FROM wide GROUP BY c_name, o_custkey, l_orderkey, o_orderdate, o_totalprice
HAVING sum(l_quantity) > 300 ORDER BY o_totalprice DESC, o_orderdate LIMIT 100;

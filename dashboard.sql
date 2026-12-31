-- KPIs
SELECT COUNT(*) AS awards, SUM(value) AS total_value FROM procurement.gold.fact_awards;
-- Trend
SELECT month, SUM(total_value) AS total_value FROM procurement.gold.buyer_spend GROUP BY month ORDER BY month;
-- Top suppliers
SELECT supplier, SUM(total_value) AS total_value FROM procurement.gold.supplier_spend GROUP BY supplier ORDER BY total_value DESC LIMIT 10;
-- By department
SELECT buyer, SUM(total_value) AS total_value FROM procurement.gold.buyer_spend GROUP BY buyer ORDER BY total_value DESC LIMIT 10;
-- By category
SELECT category, SUM(total_value) AS total_value FROM procurement.gold.buyer_spend GROUP BY category ORDER BY total_value DESC;

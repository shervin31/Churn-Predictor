SELECT country,
       COUNT(*) AS customers,
       ROUND(100.0 * AVG(churned), 1) AS churn_pct
FROM churn_db.customers
GROUP BY country
ORDER BY churn_pct DESC;
SELECT customer_id, COUNT(*) AS times
FROM churn_db.customers
GROUP BY customer_id
HAVING COUNT(*) > 1;
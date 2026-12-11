CREATE TABLE retail.gold.orders (
  order_id BIGINT,
  customer_id BIGINT,
  amount DOUBLE,
  status STRING,
  order_date DATE
);
INSERT INTO retail.gold.orders VALUES
  (101, 1, 50.0, 'placed', DATE '2024-01-01'),
  (102, 2, 75.0, 'shipped', DATE '2024-01-02'),
  (103, 1, 20.0, NULL, DATE '2024-01-03');

CREATE VIEW retail.gold.daily_revenue AS
SELECT order_date, SUM(amount) AS revenue
FROM retail.gold.orders
GROUP BY order_date;

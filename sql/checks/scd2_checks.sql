SELECT
  -- every customer must have exactly one current version
  (SELECT count(*) FROM (
      SELECT customer_id FROM cdc.dim_customers_history
      WHERE is_current GROUP BY customer_id HAVING count(*) <> 1) a)
      AS customers_without_exactly_one_current,

  -- every customer in the current-state table must have a current version
  (SELECT count(*) FROM cdc.customers c
      LEFT JOIN cdc.dim_customers_history h
             ON h.customer_id = c.customer_id AND h.is_current
      WHERE h.customer_id IS NULL)
      AS missing_current_version,

  -- the current version must equal the row in the current-state table
  (SELECT count(*) FROM cdc.dim_customers_history h
      JOIN cdc.customers c ON c.customer_id = h.customer_id
      WHERE h.is_current
        AND (h.customer_unique_id, h.customer_zip_code_prefix, h.customer_city, h.customer_state)
            IS DISTINCT FROM
            (c.customer_unique_id, c.customer_zip_code_prefix, c.customer_city, c.customer_state))
      AS current_differs_from_state,

  -- each version must end exactly when the next one starts
  (SELECT count(*) FROM (
      SELECT valid_to,
             LEAD(valid_from) OVER (PARTITION BY customer_id ORDER BY valid_from) AS next_from
      FROM cdc.dim_customers_history) x
      WHERE valid_to IS NOT NULL AND valid_to <> next_from)
      AS gaps_or_overlaps;
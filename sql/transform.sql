CREATE OR REPLACE TABLE `{target_table}` AS
SELECT
  *
FROM `{staging_table}`;

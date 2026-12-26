-- case: text_casts
-- dialect: databricks

-- statement: probe
SELECT * FROM `shop`.`orders_v1` WHERE 1 = 0

-- statement: probe
SELECT * FROM `shop`.`orders_v2` WHERE 1 = 0

-- statement: compile
-- refused: ConfigError: cast_to cannot be pushed down to databricks on a column of text: no run has shown that its cast to Int64 refuses the text a local run refuses, such as ' 7 ' with its spaces. Cast the column to String instead, or compare locally (pushdown: false).

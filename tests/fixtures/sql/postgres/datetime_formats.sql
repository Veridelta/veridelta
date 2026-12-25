-- case: datetime_formats
-- dialect: postgres

-- statement: probe
SELECT * FROM "shop"."orders_v1" WHERE 1 = 0

-- statement: probe
SELECT * FROM "shop"."orders_v2" WHERE 1 = 0

-- statement: unparsed
-- refused: ConfigError: datetime_format cannot be pushed down to postgres: it has no parse that returns NULL for a value it cannot read, so one bad row would fail the whole statement, where a local run counts such values. Compare locally instead (pushdown: false).

-- statement: compile
-- refused: ConfigError: datetime_format cannot be pushed down to postgres: it has no parse that returns NULL for a value it cannot read, so one bad row would fail the whole statement, where a local run counts such values. Compare locally instead (pushdown: false).

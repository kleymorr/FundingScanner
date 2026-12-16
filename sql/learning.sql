-- Справочники и отсутствие ещё не проверенных контрактов.
SELECT id, code, name, enabled_for_search, execution_fee_rate FROM public.exchanges ORDER BY id;
SELECT id, code FROM public.assets ORDER BY id;

-- JOIN: после этапа API здесь появятся реальные контракты.
SELECT a.code AS asset, e.name AS exchange, c.exchange_symbol, c.base_units_per_contract
FROM public.contracts c
JOIN public.exchanges e ON e.id = c.exchange_id
JOIN public.assets a ON a.id = c.asset_id
ORDER BY a.code, e.code;

-- LEFT JOIN сохраняет биржи с нулём контрактов.
SELECT e.name, count(c.id) AS contracts
FROM public.exchanges e LEFT JOIN public.contracts c ON c.exchange_id = e.id
GROUP BY e.id, e.name ORDER BY e.name;

-- Активы, представленные минимум на двух включённых площадках.
SELECT a.code, count(DISTINCT c.exchange_id) AS exchanges
FROM public.contracts c
JOIN public.assets a ON a.id = c.asset_id
JOIN public.exchanges e ON e.id = c.exchange_id
WHERE e.enabled_for_search
GROUP BY a.id, a.code HAVING count(DISTINCT c.exchange_id) >= 2;

-- Индексы и объём. На маленьких таблицах Seq Scan может быть дешевле индекса.
SELECT tablename, indexname, indexdef FROM pg_indexes WHERE schemaname='public' ORDER BY tablename, indexname;
SELECT pg_size_pretty(pg_database_size(current_database())) AS database_size;
SELECT relname, pg_size_pretty(pg_total_relation_size(relid)) AS total_size
FROM pg_stat_user_tables ORDER BY pg_total_relation_size(relid) DESC;

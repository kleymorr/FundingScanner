-- Запуски: фактическое время, статус и причины остановки.
SELECT id, purpose, source_run_id, storage_format, started_at, finished_at, status,
       summary->>'stop_reason' AS stop_reason,
       summary->>'http_attempts' AS http_attempts
FROM public.probe_runs ORDER BY started_at DESC;

-- JOIN наблюдений с реестром бирж и контрактов.
SELECT o.run_id, e.name, c.exchange_symbol, o.source, count(*) AS observations,
       min(o.received_at) AS first_received, max(o.received_at) AS last_received
FROM public.market_observations o
LEFT JOIN public.exchanges e ON e.id=o.exchange_id
LEFT JOIN public.contracts c ON c.id=o.contract_id
GROUP BY o.run_id,e.name,c.exchange_symbol,o.source ORDER BY 1,2,3,4;

-- Доля контрольных снимков, прошедших техническую проверку.
-- Это не доля прибыльных связок и не оборотный фильтр.
SELECT s.run_id,e.code,c.exchange_symbol,s.kind,count(*) AS total,
       count(*) FILTER (WHERE s.usable) AS usable,
       round(100.0*count(*) FILTER (WHERE s.usable)/count(*),2) AS usable_pct
FROM public.probe_samples s
JOIN public.contracts c ON c.id=s.contract_id
JOIN public.exchanges e ON e.id=c.exchange_id
GROUP BY s.run_id,e.code,c.exchange_symbol,s.kind ORDER BY 1,2,3,4;

-- Последние ставки исходного полного capture (format 1), без исторических replay.
-- Для compact JOIN версии с подтверждением: sql/compact_review.sql.
-- Последнее отдельно полученное расписание в том же запуске.
-- В delta следующий расчёт может отсутствовать: NULL отдельного сообщения не означает
-- исчезновение расписания. Показываем обе давности, не выдаём их за единый снимок.
SELECT DISTINCT ON (o.contract_id) e.code,c.exchange_symbol,o.funding_rate,
       n.next_funding_at,o.received_at AS rate_received_at,
       n.received_at AS schedule_received_at,o.source_event_at,o.source_generated_at
FROM public.market_observations o
JOIN public.probe_runs r ON r.id=o.run_id
JOIN public.contracts c ON c.id=o.contract_id
JOIN public.exchanges e ON e.id=c.exchange_id
LEFT JOIN LATERAL (
    SELECT t.next_funding_at,t.received_at FROM public.market_observations t
    WHERE t.run_id=o.run_id AND t.contract_id=o.contract_id AND t.next_funding_at IS NOT NULL
    ORDER BY t.received_at DESC LIMIT 1
) n ON true
WHERE o.funding_rate IS NOT NULL AND r.purpose='capture' AND o.storage_format=1
ORDER BY o.contract_id,o.received_at DESC;

-- Измерение размера таблиц вместе с индексами.
SELECT relname,pg_size_pretty(pg_total_relation_size(relid)) AS bytes
FROM pg_stat_user_tables ORDER BY pg_total_relation_size(relid) DESC;

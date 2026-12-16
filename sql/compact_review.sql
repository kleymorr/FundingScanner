-- Реальный capture и повторное воспроизведение нельзя смешивать как новые данные.
SELECT id, purpose, source_run_id, storage_format, status, started_at,
       summary->>'checkpoints_exact' AS checkpoints_exact
FROM public.probe_runs ORDER BY started_at;

-- JOIN подтверждения со своей версией: обе стороны принадлежат одному контракту и прогону.
-- sampled_at — момент проверки, last_received_at — реальное получение источника.
SELECT s.run_id,r.purpose,e.code,c.exchange_symbol,s.kind,s.sampled_at,
       s.last_received_at,s.source_event_at,s.source_generated_at,
       s.received_monotonic_ns,s.usable,s.reasons,
       o.seq AS value_observation_seq,o.bid,o.ask,o.funding_rate,o.next_funding_at,
       s.state->'window'->>'count' AS messages_in_window,
       s.state->'window'->>'max_raw_age_ms' AS max_uncorrected_age_ms
FROM public.probe_samples s
JOIN public.probe_runs r ON r.id=s.run_id
JOIN public.market_observations o ON o.run_id=s.run_id
    AND o.seq=s.value_observation_seq AND o.contract_id=s.contract_id
JOIN public.contracts c ON c.id=s.contract_id
JOIN public.exchanges e ON e.id=c.exchange_id
WHERE s.storage_format=2
ORDER BY r.started_at DESC,s.seq DESC LIMIT 24;

-- Все непригодные контрольные чтения: ни повторное получение, ни таймер не снимают stale.
SELECT r.purpose,s.run_id,e.code,c.exchange_symbol,s.kind,s.sampled_at,
       s.last_received_at,s.reasons,s.state->'witness'->>'source_ms' AS source_ms
FROM public.probe_samples s
JOIN public.probe_runs r ON r.id=s.run_id
JOIN public.contracts c ON c.id=s.contract_id
JOIN public.exchanges e ON e.id=c.exchange_id
WHERE s.storage_format=2 AND NOT s.usable ORDER BY s.run_id,s.seq;

-- Логический размер строк каждого прогона. Это не физический размер БД с индексами/WAL.
WITH sizes AS (
    SELECT run_id,pg_column_size(o) AS bytes FROM public.market_observations o
    UNION ALL
    SELECT run_id,pg_column_size(s) FROM public.probe_samples s
)
SELECT r.id,r.purpose,r.storage_format,count(*) AS rows,sum(bytes) AS logical_row_bytes
FROM sizes z JOIN public.probe_runs r ON r.id=z.run_id
GROUP BY r.id ORDER BY r.started_at;

-- Редкие диагностические окна следующих capture-прогонов.
-- Пока их нет: исторический replay не выдумывает старые монотонные измерения.
SELECT o.run_id,o.received_at,o.received_monotonic_ns,
       CASE WHEN o.storage_format=2 THEN o.selected_payload->'data'->'selected_payload'
            ELSE o.selected_payload END AS diagnostics
FROM public.market_observations o JOIN public.probe_runs r ON r.id=o.run_id
WHERE o.source='diagnostic_window' AND r.purpose='capture' ORDER BY o.run_id,o.seq;

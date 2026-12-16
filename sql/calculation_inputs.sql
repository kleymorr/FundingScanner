-- Реальные настройки комиссий: NULL означает неизвестное, не нулевую комиссию.
SELECT code,execution_fee_rate,
       CASE WHEN execution_fee_rate IS NULL THEN 'unknown' ELSE 'manual_value_present' END AS fee_status
FROM public.exchanges ORDER BY code;

-- Каталог входных контрактов и комиссии каждой стороны; значения из старого проекта не нужны.
SELECT c.id,a.code AS asset,e.code AS exchange,c.exchange_symbol,c.market_type,
       c.settlement_currency,c.base_units_per_contract,e.execution_fee_rate
FROM public.contracts c
JOIN public.assets a ON a.id=c.asset_id
JOIN public.exchanges e ON e.id=c.exchange_id
ORDER BY a.code,e.code;

-- Воспроизводимые capture для расчётов. Replay не считается новым рынком.
SELECT r.id,r.storage_format,r.purpose,r.status,r.started_at,r.finished_at,
       COALESCE(r.limits->>'source_policy_version','1') AS source_policy_version,
       count(s.seq) AS saved_checkpoints
FROM public.probe_runs r LEFT JOIN public.probe_samples s ON s.run_id=r.id
WHERE r.purpose='capture'
GROUP BY r.id ORDER BY r.started_at;

-- Пример compact JOIN: цены версии и фактические времена последнего получения.
-- Это исторические входы; sampled_at не обновляет received/source timestamp.
SELECT s.run_id,c.exchange_symbol,e.code,s.kind,s.sampled_at,s.last_received_at,
       o.bid,o.ask,o.funding_rate,o.next_funding_at,s.usable,s.reasons
FROM public.probe_samples s
JOIN public.market_observations o ON o.run_id=s.run_id AND o.seq=s.value_observation_seq
    AND o.contract_id=s.contract_id
JOIN public.contracts c ON c.id=s.contract_id
JOIN public.exchanges e ON e.id=c.exchange_id
JOIN public.probe_runs r ON r.id=s.run_id
WHERE s.storage_format=2 AND r.purpose='capture'
ORDER BY r.started_at DESC,s.seq DESC LIMIT 8;

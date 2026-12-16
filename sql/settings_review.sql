BEGIN READ ONLY;
SELECT code, enabled_for_search, execution_fee_rate AS fee_fraction,
       execution_fee_rate * 100 AS fee_percent
FROM public.exchanges ORDER BY code;

-- Search flags do not remove personal watchlist membership.
SELECT a.code AS asset, l.code AS long_exchange, s.code AS short_exchange,
       l.enabled_for_search AS long_enabled, s.enabled_for_search AS short_enabled,
       p.pinned_at
FROM public.pinned_pairs p
JOIN public.assets a ON a.id=p.asset_id
JOIN public.exchanges l ON l.id=p.long_exchange_id
JOIN public.exchanges s ON s.id=p.short_exchange_id
ORDER BY a.code,l.code,s.code;
COMMIT;

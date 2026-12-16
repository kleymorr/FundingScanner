-- Read-only DBeaver examples. The empty watchlist is a valid result.
BEGIN READ ONLY;

-- A pin is an asset plus explicit long/short venues, never a trade entry.
SELECT a.code AS asset, l.name AS long_exchange, s.name AS short_exchange,
       p.pinned_at,
       l.enabled_for_search AS long_enabled_for_search,
       s.enabled_for_search AS short_enabled_for_search
FROM public.pinned_pairs p
JOIN public.assets a ON a.id = p.asset_id
JOIN public.exchanges l ON l.id = p.long_exchange_id
JOIN public.exchanges s ON s.id = p.short_exchange_id
ORDER BY p.pinned_at, a.code, l.code, s.code;

SELECT a.code AS asset, count(*) AS pinned_directions
FROM public.pinned_pairs p
JOIN public.assets a ON a.id = p.asset_id
GROUP BY a.code
ORDER BY a.code;

SELECT conname, pg_get_constraintdef(oid) AS definition
FROM pg_constraint
WHERE conrelid = 'public.pinned_pairs'::regclass
ORDER BY conname;

COMMIT;

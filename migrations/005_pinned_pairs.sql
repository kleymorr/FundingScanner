-- One personal watchlist; current scope is USDT-settled perpetuals only.
CREATE TABLE public.pinned_pairs (
    asset_id smallint NOT NULL REFERENCES public.assets(id) ON DELETE RESTRICT,
    long_exchange_id smallint NOT NULL REFERENCES public.exchanges(id) ON DELETE RESTRICT,
    short_exchange_id smallint NOT NULL REFERENCES public.exchanges(id) ON DELETE RESTRICT,
    pinned_at timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (asset_id, long_exchange_id, short_exchange_id),
    CHECK (long_exchange_id <> short_exchange_id)
);
COMMENT ON TABLE public.pinned_pairs IS
    'Personal watchlist of asset + long venue + short venue, USDT perpetual scope. Not positions or virtual entries. Independent of search filters, quotes and capture runs.';
COMMENT ON COLUMN public.pinned_pairs.pinned_at IS
    'When watchlist membership was created; not a trade entry time or funding settlement.';

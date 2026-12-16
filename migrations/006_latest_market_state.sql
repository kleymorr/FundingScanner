-- Catalog expansion only; contracts are registered after public identity validation.
INSERT INTO public.assets(code) VALUES ('ZEC'),('XRP'),('SOL'),('AKE'),('HYPE'),('NEAR'),('1000PEPE'),('UAI')
ON CONFLICT(code) DO NOTHING;
CREATE TABLE public.latest_market_state (
    contract_id bigint NOT NULL REFERENCES public.contracts(id) ON DELETE RESTRICT,
    kind text NOT NULL CHECK(kind IN ('quotes','funding')),
    run_id uuid NOT NULL REFERENCES public.probe_runs(id) ON DELETE RESTRICT,
    sampled_at timestamptz NOT NULL,
    payload jsonb NOT NULL CHECK(jsonb_typeof(payload)='object'),
    PRIMARY KEY(contract_id,kind)
) WITH (fillfactor=70, autovacuum_vacuum_threshold=100, autovacuum_vacuum_scale_factor=0.1);
COMMENT ON TABLE public.latest_market_state IS 'Last sampled state per contract and kind, overwritten, no market tick history. DB timestamps never assert source freshness.';

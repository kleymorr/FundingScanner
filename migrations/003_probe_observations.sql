CREATE TABLE public.probe_runs (
    id uuid PRIMARY KEY,
    started_at timestamptz NOT NULL,
    finished_at timestamptz,
    status text NOT NULL CHECK (status IN ('preparing','running','complete','incomplete','failed','interrupted')),
    limits jsonb NOT NULL,
    summary jsonb NOT NULL DEFAULT '{}'::jsonb
);

CREATE TABLE public.market_observations (
    run_id uuid NOT NULL REFERENCES public.probe_runs(id) ON DELETE RESTRICT,
    seq bigint NOT NULL CHECK (seq > 0),
    exchange_id smallint REFERENCES public.exchanges(id) ON DELETE RESTRICT,
    contract_id bigint REFERENCES public.contracts(id) ON DELETE RESTRICT,
    symbol text,
    source text NOT NULL,
    transport text NOT NULL CHECK (transport IN ('rest','ws','internal')),
    received_at timestamptz NOT NULL,
    request_started_at timestamptz,
    source_event_at timestamptz,
    source_transaction_at timestamptz,
    source_generated_at timestamptz,
    connection_id uuid,
    message_type text,
    bid numeric,
    ask numeric,
    funding_rate numeric,
    next_funding_at timestamptz,
    funding_interval_minutes integer,
    turnover_usdt numeric,
    http_status integer,
    response_code integer,
    rtt_ms double precision,
    error text,
    selected_payload jsonb NOT NULL,
    PRIMARY KEY (run_id, seq)
);
CREATE INDEX observations_contract_time_idx ON public.market_observations(contract_id, received_at);

CREATE TABLE public.probe_samples (
    run_id uuid NOT NULL REFERENCES public.probe_runs(id) ON DELETE RESTRICT,
    seq bigint NOT NULL,
    contract_id bigint NOT NULL REFERENCES public.contracts(id) ON DELETE RESTRICT,
    sampled_at timestamptz NOT NULL,
    kind text NOT NULL CHECK (kind IN ('quotes','funding')),
    usable boolean NOT NULL,
    reasons text[] NOT NULL,
    state jsonb NOT NULL,
    PRIMARY KEY (run_id, seq)
);
CREATE INDEX samples_contract_time_idx ON public.probe_samples(contract_id, sampled_at);

COMMENT ON TABLE public.market_observations IS 'Selected public source observations, including errors; no order sizes/depth. Null values preserve missing data.';
COMMENT ON COLUMN public.market_observations.selected_payload IS 'Allowlisted original fields for replay; no full multi-symbol response. nextFundingTime is a future event, not data freshness.';
COMMENT ON TABLE public.probe_samples IS 'Quality of local state at 3s/2s cadence; not positions or trade recommendations. Field evidence references run-local observation seq.';

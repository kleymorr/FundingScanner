ALTER TABLE public.probe_runs
    ADD COLUMN storage_format smallint NOT NULL DEFAULT 1 CHECK (storage_format IN (1,2)),
    ADD COLUMN purpose text NOT NULL DEFAULT 'capture' CHECK (purpose IN ('capture','replay')),
    ADD COLUMN source_run_id uuid REFERENCES public.probe_runs(id) ON DELETE RESTRICT,
    ADD CONSTRAINT replay_requires_source CHECK ((purpose = 'replay') = (source_run_id IS NOT NULL)),
    ADD CONSTRAINT run_format_unique UNIQUE (id,storage_format);

ALTER TABLE public.market_observations
    ADD COLUMN storage_format smallint NOT NULL DEFAULT 1,
    ADD COLUMN source_receive_seq bigint,
    ADD COLUMN received_monotonic_ns bigint CHECK (received_monotonic_ns > 0),
    ADD CONSTRAINT observation_run_format FOREIGN KEY (run_id,storage_format)
        REFERENCES public.probe_runs(id,storage_format) ON DELETE RESTRICT,
    ADD CONSTRAINT observation_contract_reference UNIQUE (run_id,seq,contract_id);

ALTER TABLE public.probe_samples
    ADD COLUMN storage_format smallint NOT NULL DEFAULT 1,
    ADD COLUMN value_observation_seq bigint,
    ADD COLUMN source_receive_seq bigint,
    ADD COLUMN last_received_at timestamptz,
    ADD COLUMN source_event_at timestamptz,
    ADD COLUMN source_transaction_at timestamptz,
    ADD COLUMN source_generated_at timestamptz,
    ADD COLUMN received_monotonic_ns bigint CHECK (received_monotonic_ns > 0),
    ADD CONSTRAINT sample_run_format FOREIGN KEY (run_id,storage_format)
        REFERENCES public.probe_runs(id,storage_format) ON DELETE RESTRICT,
    ADD CONSTRAINT sample_value_reference FOREIGN KEY (run_id,value_observation_seq,contract_id)
        REFERENCES public.market_observations(run_id,seq,contract_id) ON DELETE RESTRICT,
    ADD CONSTRAINT compact_sample_requires_version CHECK
        (storage_format <> 2 OR (value_observation_seq IS NOT NULL AND
         (state->>'type') IS NOT DISTINCT FROM 'confirmation'));
CREATE INDEX samples_value_reference_idx ON public.probe_samples(run_id,value_observation_seq,contract_id)
    WHERE value_observation_seq IS NOT NULL;
COMMENT ON COLUMN public.market_observations.source_receive_seq IS
    'Incoming-event sequence, not an observation FK. Duplicate source messages may have no DB row.';
COMMENT ON COLUMN public.probe_samples.last_received_at IS
    'Actual last accepted market-message receipt; sampled_at never refreshes it.';
COMMENT ON COLUMN public.probe_samples.received_monotonic_ns IS
    'Local process monotonic receipt clock; NULL for historical replay. Not UTC or exchange time.';

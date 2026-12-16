CREATE TABLE public.exchanges (
    id smallint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    code text NOT NULL UNIQUE CHECK (code ~ '^[a-z][a-z0-9_]*$'),
    name text NOT NULL CHECK (length(name) > 0),
    enabled_for_search boolean NOT NULL DEFAULT true,
    execution_fee_rate numeric(12,10) CHECK (execution_fee_rate >= 0 AND execution_fee_rate < 1)
);
COMMENT ON COLUMN public.exchanges.execution_fee_rate IS
    'Доля единицы за одно исполнение. NULL = комиссия ещё не задана; не заменять нулём.';

CREATE TABLE public.assets (
    id smallint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    code text NOT NULL UNIQUE CHECK (code ~ '^[A-Z0-9]+$')
);

CREATE TABLE public.contracts (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    exchange_id smallint NOT NULL REFERENCES public.exchanges(id) ON DELETE RESTRICT,
    asset_id smallint NOT NULL REFERENCES public.assets(id) ON DELETE RESTRICT,
    exchange_symbol text NOT NULL CHECK (length(exchange_symbol) > 0),
    market_type text NOT NULL DEFAULT 'perpetual' CHECK (market_type = 'perpetual'),
    settlement_currency text NOT NULL DEFAULT 'USDT' CHECK (settlement_currency = 'USDT'),
    base_units_per_contract numeric(30,12) NOT NULL CHECK (base_units_per_contract > 0),
    verified_at timestamptz NOT NULL,
    UNIQUE (exchange_id, exchange_symbol)
);
CREATE INDEX contracts_asset_exchange_idx ON public.contracts(asset_id, exchange_id);
COMMENT ON TABLE public.contracts IS
    'Только проверенные адаптером контракты. Биржевые символы и множители не угадывать.';

-- Временные учебные строки: в конце ROLLBACK. Это не данные биржи.
BEGIN;
INSERT INTO public.contracts(exchange_id, asset_id, exchange_symbol, base_units_per_contract, verified_at)
SELECT e.id, a.id, 'STAGE2_TEST_' || a.code || 'USDT', 1, CURRENT_TIMESTAMP
FROM public.exchanges e CROSS JOIN public.assets a;

DO $$
DECLARE
  total integer;
  venues integer := (SELECT count(*) FROM public.exchanges);
  assets integer := (SELECT count(*) FROM public.assets);
BEGIN
  SELECT count(*) INTO total FROM public.contracts c
    JOIN public.exchanges e ON e.id=c.exchange_id
    JOIN public.assets a ON a.id=c.asset_id
    WHERE c.exchange_symbol LIKE 'STAGE2_TEST_%';
  IF total <> venues * assets THEN RAISE EXCEPTION 'JOIN expected %, got %', venues * assets, total; END IF;

  SELECT count(*) INTO total FROM (
    SELECT asset_id FROM public.contracts WHERE exchange_symbol LIKE 'STAGE2_TEST_%'
    GROUP BY asset_id HAVING count(DISTINCT exchange_id)=venues
  ) groups;
  IF total <> assets THEN RAISE EXCEPTION 'Aggregate expected %, got %', assets, total; END IF;

  BEGIN
    INSERT INTO public.contracts(exchange_id, asset_id, exchange_symbol, base_units_per_contract, verified_at)
    VALUES (-1, -1, 'INVALID_FK', 1, CURRENT_TIMESTAMP);
    RAISE EXCEPTION 'Foreign key accepted invalid ids';
  EXCEPTION WHEN foreign_key_violation THEN NULL;
  END;

  BEGIN
    INSERT INTO public.contracts(exchange_id, asset_id, exchange_symbol, base_units_per_contract, verified_at)
    SELECT exchange_id, asset_id, exchange_symbol, 1, verified_at FROM public.contracts LIMIT 1;
    RAISE EXCEPTION 'Unique constraint accepted duplicate';
  EXCEPTION WHEN unique_violation THEN NULL;
  END;

  BEGIN
    INSERT INTO public.contracts(exchange_id, asset_id, exchange_symbol, base_units_per_contract, verified_at)
    SELECT exchange_id, asset_id, 'INVALID_MULTIPLIER', 0, verified_at FROM public.contracts LIMIT 1;
    RAISE EXCEPTION 'Check constraint accepted zero multiplier';
  EXCEPTION WHEN check_violation THEN NULL;
  END;
END $$;
ROLLBACK;
SELECT 'PASS: JOIN, GROUP BY, FK, UNIQUE, CHECK; fixtures rolled back' AS result;

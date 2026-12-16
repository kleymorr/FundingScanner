-- Twenty shared USDT perpetual assets selected by their weakest venue turnover.
INSERT INTO public.assets(code) VALUES
    ('RIVER'), ('AVAX'), ('BTW'), ('TRUMP'), ('XLM'),
    ('AT'), ('INJ'), ('BCH'), ('TRX'), ('LTC'),
    ('OP'), ('CAP'), ('LINK'), ('HBAR'), ('TIA'),
    ('WLD'), ('APT'), ('UNI'), ('FARTCOIN'), ('BARD')
ON CONFLICT (code) DO NOTHING;

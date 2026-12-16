-- Reviewed shared perpetual assets. Contracts use verified exchange metadata.
INSERT INTO public.assets(code) VALUES
    ('EDEN'), ('BNB'), ('ARB'), ('ENA'), ('AAVE'),
    ('SUI'), ('DOGE'), ('TAO'), ('ADA'), ('PIEVERSE')
ON CONFLICT (code) DO NOTHING;

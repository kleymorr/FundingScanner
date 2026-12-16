INSERT INTO public.exchanges (code, name)
VALUES ('okx', 'OKX')
ON CONFLICT (code) DO NOTHING;

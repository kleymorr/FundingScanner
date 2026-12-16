INSERT INTO public.exchanges (code, name)
VALUES ('kucoin', 'KuCoin')
ON CONFLICT (code) DO NOTHING;

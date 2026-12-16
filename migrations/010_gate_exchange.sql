INSERT INTO public.exchanges (code, name) VALUES ('gate', 'Gate') ON CONFLICT (code) DO NOTHING;

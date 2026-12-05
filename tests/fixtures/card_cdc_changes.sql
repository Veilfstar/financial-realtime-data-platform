BEGIN;
INSERT INTO public.merchants(merchant_id, merchant_name, mcc, is_online, city, country)
VALUES ('smoke_cdc_update', 'Synthetic CDC update', 5812, true, 'Ha Noi', 'VN'),
       ('smoke_cdc_delete', 'Synthetic CDC delete', 5812, false, 'Ha Noi', 'VN')
ON CONFLICT (merchant_id) DO NOTHING;
UPDATE public.merchants SET mcc = 5999 WHERE merchant_id = 'smoke_cdc_update';
DELETE FROM public.merchants WHERE merchant_id = 'smoke_cdc_delete';

INSERT INTO public.customers(customer_id, city, risk_tier, kyc_level, updated_ts)
VALUES ('smoke_cdc_customer', 'Ha Noi', 'standard', 1, TIMESTAMP '2026-10-20 09:00:00'),
       ('smoke_cdc_customer', 'Ha Noi', 'standard', 1, TIMESTAMP '2026-10-21 09:00:00')
ON CONFLICT (customer_id, updated_ts) DO NOTHING;
UPDATE public.customers SET kyc_level = 2
WHERE customer_id = 'smoke_cdc_customer' AND updated_ts = TIMESTAMP '2026-10-20 09:00:00';
DELETE FROM public.customers
WHERE customer_id = 'smoke_cdc_customer' AND updated_ts = TIMESTAMP '2026-10-21 09:00:00';
COMMIT;

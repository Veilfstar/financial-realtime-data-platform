INSERT INTO public.m_loan_delinquency_tag_history
  (id, delinquency_range_id, loan_id, addedon_date, liftedon_date, created_by, created_on_utc,
   version, last_modified_by, last_modified_on_utc)
SELECT 9000001, delinquency_range_id, loan_id, addedon_date, liftedon_date, created_by, now(),
       version, last_modified_by, now()
FROM public.m_loan_delinquency_tag_history WHERE id <> 9000001 ORDER BY id LIMIT 1
ON CONFLICT (id) DO NOTHING;

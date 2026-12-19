CREATE TABLE public.accounts (
    account_id text PRIMARY KEY,
    name text NOT NULL,
    tier text NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now()
);

INSERT INTO public.accounts (account_id, name, tier)
SELECT 'acct-' || lpad(id::text, 3, '0'),
       'Synthetic Account ' || id,
       CASE WHEN id % 3 = 0 THEN 'premium' ELSE 'standard' END
FROM generate_series(1, 12) AS accounts(id);

CREATE PUBLICATION minibank_accounts_pub FOR TABLE public.accounts;

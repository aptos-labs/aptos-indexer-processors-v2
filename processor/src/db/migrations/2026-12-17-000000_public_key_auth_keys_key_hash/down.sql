-- Fails if a stored public_key is longer than 500 characters, such as an
-- ML-DSA-44 key. Delete those rows first to revert.

DROP INDEX IF EXISTS pkak_pub_key_index;

ALTER TABLE public_key_auth_keys ALTER COLUMN public_key TYPE VARCHAR(500);

ALTER TABLE public_key_auth_keys DROP CONSTRAINT public_key_auth_keys_pkey;
ALTER TABLE public_key_auth_keys
ADD PRIMARY KEY (auth_key, public_key, public_key_type);
ALTER TABLE public_key_auth_keys DROP COLUMN public_key_hash;

CREATE INDEX IF NOT EXISTS pkak_pub_key_type_index
ON public_key_auth_keys (public_key, public_key_type);

-- Fails if a stored public_key is longer than 500 characters, such as an
-- ML-DSA-44 key, or an account_public_key is longer than 13000 characters.
-- Delete those rows first to revert.

DROP INDEX IF EXISTS pkak_pub_key_index;

-- public_key cannot change type while the generated column reads it.
ALTER TABLE public_key_auth_keys DROP CONSTRAINT public_key_auth_keys_pkey;
ALTER TABLE public_key_auth_keys DROP COLUMN public_key_hash;

ALTER TABLE public_key_auth_keys ALTER COLUMN public_key TYPE VARCHAR(500);
ALTER TABLE public_key_auth_keys
ALTER COLUMN account_public_key TYPE VARCHAR(13000);

ALTER TABLE public_key_auth_keys
ADD PRIMARY KEY (auth_key, public_key, public_key_type);

CREATE INDEX IF NOT EXISTS pkak_pub_key_type_index
ON public_key_auth_keys (public_key, public_key_type);

-- Store public keys of any length. An ML-DSA-44 key is 2626 hex characters,
-- which does not fit VARCHAR(500), and a btree index over the full key
-- exceeds the 2704-byte index row limit. Rows are keyed by a SHA-256 of the
-- key instead, and lookups by key use a hash index.

ALTER TABLE public_key_auth_keys ALTER COLUMN public_key TYPE TEXT;

-- Lowercase hex SHA-256 of the UTF-8 bytes of `public_key`, as the processor
-- computes it.
ALTER TABLE public_key_auth_keys ADD COLUMN public_key_hash VARCHAR(64);
UPDATE public_key_auth_keys
SET public_key_hash = encode(sha256(convert_to(public_key, 'UTF8')), 'hex');
ALTER TABLE public_key_auth_keys ALTER COLUMN public_key_hash SET NOT NULL;

ALTER TABLE public_key_auth_keys DROP CONSTRAINT public_key_auth_keys_pkey;
ALTER TABLE public_key_auth_keys
ADD PRIMARY KEY (auth_key, public_key_hash, public_key_type);

-- Serves `public_key = ... AND public_key_type = ...` lookups.
DROP INDEX IF EXISTS pkak_pub_key_type_index;
CREATE INDEX IF NOT EXISTS pkak_pub_key_index
ON public_key_auth_keys USING HASH (public_key);

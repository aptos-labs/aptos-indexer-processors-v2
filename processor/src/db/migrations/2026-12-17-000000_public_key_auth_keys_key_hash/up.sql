-- Store public keys of any length. An ML-DSA-44 key is 2626 hex characters,
-- which does not fit VARCHAR(500), and a btree index over the full key
-- exceeds the 2704-byte index row limit. Rows are keyed by a SHA-256 of the
-- key instead, and lookups by key use a hash index.

ALTER TABLE public_key_auth_keys ALTER COLUMN public_key TYPE TEXT;

-- A MultiKey holds up to 32 keys, so its serialized form can be far longer
-- than 13000 characters: 5 ML-DSA-44 keys already exceed it.
ALTER TABLE public_key_auth_keys ALTER COLUMN account_public_key TYPE TEXT;

-- Lowercase hex SHA-256 of the key string. Keys are stored as `0x`-prefixed
-- hex, which contains no backslash, so the bytea cast yields the string's
-- UTF-8 bytes.
ALTER TABLE public_key_auth_keys
ADD COLUMN public_key_hash VARCHAR(64)
GENERATED ALWAYS AS (encode(sha256(public_key::bytea), 'hex')) STORED;

ALTER TABLE public_key_auth_keys DROP CONSTRAINT public_key_auth_keys_pkey;
ALTER TABLE public_key_auth_keys
ADD PRIMARY KEY (auth_key, public_key_hash, public_key_type);

-- Serves `public_key = ... AND public_key_type = ...` lookups.
DROP INDEX IF EXISTS pkak_pub_key_type_index;
CREATE INDEX IF NOT EXISTS pkak_pub_key_index
ON public_key_auth_keys USING HASH (public_key);

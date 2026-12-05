# secrets/

Local-only key material. Everything in this folder **except this README** is
git-ignored and mounted **read-only** into the Airflow containers at
`/opt/airflow/secrets`.

| File | What | Commit? |
|---|---|---|
| `rsa_key.p8` | Snowflake private key (PKCS#8, PEM) for `SVC_AIRFLOW` | **Never** |
| `rsa_key.pub` | Matching public key (goes into Snowflake) | No (not secret, but not needed in git) |

## 1. Create the key pair

Run from the repo root. Snowflake requires an RSA key of at least 2048 bits
([key-pair auth docs](https://docs.snowflake.com/en/user-guide/key-pair-auth)).

**Option A: unencrypted private key (used for this local demo)**

```bash
umask 077
openssl genrsa 2048 | openssl pkcs8 -topk8 -inform PEM -out secrets/rsa_key.p8 -nocrypt
openssl rsa -in secrets/rsa_key.p8 -pubout -out secrets/rsa_key.pub
chmod 600 secrets/rsa_key.p8
```

Leave `SNOWFLAKE_PRIVATE_KEY_PASSPHRASE` empty in `.env`.

**Option B: encrypted private key (recommended outside a local demo)**

```bash
umask 077
openssl genrsa 2048 | openssl pkcs8 -topk8 -v2 aes-256-cbc -inform PEM -out secrets/rsa_key.p8
openssl rsa -in secrets/rsa_key.p8 -pubout -out secrets/rsa_key.pub
chmod 600 secrets/rsa_key.p8
```

`openssl` asks for the passphrase interactively. Put the same value in `.env` as
`SNOWFLAKE_PRIVATE_KEY_PASSPHRASE`. Airflow passes it as the connection password,
and dbt reads it as `private_key_passphrase`.

Trade-off: with Option A, anyone who can read `rsa_key.p8` can log in as
`SVC_AIRFLOW`. With Option B, they also need the passphrase. But the passphrase
then sits in `.env` on the same disk, so on a single-user workstation the extra
protection is small. It matters more for backups, copied laptops and CI secrets.

## 2. Get the public key as one line (for the SQL script)

```bash
grep -v -- '-----' secrets/rsa_key.pub | tr -d '\n'; echo
```

Paste the output (no `BEGIN`/`END` lines, no line breaks) into the
`RSA_PUBLIC_KEY = '...'` placeholder of `snowflake/00_account_setup.sql` **in
Snowsight only**. Do not commit the pasted key.

## 3. Verify the fingerprint

```bash
openssl rsa -pubin -in secrets/rsa_key.pub -outform DER | openssl dgst -sha256 -binary | openssl enc -base64
```

It must equal the value after `SHA256:` in `RSA_PUBLIC_KEY_FP` from
`DESC USER SVC_AIRFLOW;` (see the verification section of `00_account_setup.sql`).

## 4. Rotation (later)

Generate a new pair, then
`ALTER USER SVC_AIRFLOW SET RSA_PUBLIC_KEY_2 = '<new key>';`. Switch the
containers to the new private key, then `ALTER USER SVC_AIRFLOW UNSET RSA_PUBLIC_KEY;`.

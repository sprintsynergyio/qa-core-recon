# Snowflake live acceptance

The Snowflake reader is tested with a fake connection. This is the procedure for the first live run on a Snowflake trial account. It reads one table with `SELECT` only; the setup SQL below is run by you in Snowsight, not by the tool.

## 1. Trial account

1. Sign up at <https://signup.snowflake.com/> (30-day trial). Any edition, cloud, and region works.
2. In Snowsight, open the account menu (bottom left) and choose **View account details** (under your account), then copy the **Account identifier** (`ORGNAME-ACCOUNTNAME`). Use it with a hyphen, for example `myorg-myaccount`.

## 2. Key pair for a service user

Snowflake is phasing out password-only sign-in, so the check uses key-pair authentication for a service user. On your machine:

```sh
openssl genrsa 2048 | openssl pkcs8 -topk8 -inform PEM -out rsa_key.p8 -nocrypt
openssl rsa -in rsa_key.p8 -pubout -out rsa_key.pub
```

Keep `rsa_key.p8` private. Copy the body of `rsa_key.pub` (the lines between `-----BEGIN PUBLIC KEY-----` and `-----END PUBLIC KEY-----`, joined into one line).

## 3. Warehouse, table, read-only role, and user

In a Snowsight worksheet, as `ACCOUNTADMIN`:

```sql
CREATE WAREHOUSE IF NOT EXISTS RECON_WH
  WAREHOUSE_SIZE = XSMALL AUTO_SUSPEND = 60 AUTO_RESUME = TRUE INITIALLY_SUSPENDED = TRUE;
CREATE DATABASE IF NOT EXISTS RECON_DEMO;
CREATE ROLE IF NOT EXISTS RECON_READER;
GRANT USAGE ON WAREHOUSE RECON_WH TO ROLE RECON_READER;
GRANT USAGE ON DATABASE RECON_DEMO TO ROLE RECON_READER;
GRANT USAGE ON SCHEMA RECON_DEMO.PUBLIC TO ROLE RECON_READER;
CREATE USER IF NOT EXISTS RECON_SVC
  TYPE = SERVICE DEFAULT_ROLE = RECON_READER DEFAULT_WAREHOUSE = RECON_WH
  RSA_PUBLIC_KEY = '<the one-line public key body>';
GRANT ROLE RECON_READER TO USER RECON_SVC;
```

Then load the demo table. From a clone of this repository:

```sh
python scripts/snowflake_demo_sql.py > /tmp/recon_demo.sql
```

Paste `/tmp/recon_demo.sql` into the worksheet and run all of it (it creates `RECON_DEMO.PUBLIC.PAYMENTS` with the 200 rows of `examples/demo/data/match/target.csv`), then:

```sql
GRANT SELECT ON TABLE RECON_DEMO.PUBLIC.PAYMENTS TO ROLE RECON_READER;
```

## 4. Run

```sh
pip install -e ".[dev,snowflake]"
cp examples/snowflake/match.yaml /tmp/snowflake-match.yaml
# In /tmp/snowflake-match.yaml, replace myorg-myaccount (twice) with your account identifier.
export SNOWFLAKE_USER=RECON_SVC
export SNOWFLAKE_PRIVATE_KEY_FILE=/path/to/rsa_key.p8
qa-core-recon validate --spec /tmp/snowflake-match.yaml --check-data   # expect: data ok, exit 0
qa-core-recon run --spec /tmp/snowflake-match.yaml --out /tmp/sf-match  # expect: match, exit 0
```

Run the commands from the repository root, because the spec names the source CSV by a relative path.

Then change one row and run again:

```sql
UPDATE RECON_DEMO.PUBLIC.PAYMENTS SET "amount" = "amount" + 0.01 WHERE "txn_id" = 'TXN000001';
```

```sh
qa-core-recon run --spec /tmp/snowflake-match.yaml --out /tmp/sf-changed  # expect: mismatch, exit 1
```

Send back the four outputs (the exit codes and the `report.md` files), the PySpark and snowflake-connector-python versions (`pip show pyspark snowflake-connector-python`), and the OS. They are recorded in `docs/acceptance/`. Do not send the key file.

## 5. Clean up

```sql
DROP USER IF EXISTS RECON_SVC;
DROP ROLE IF EXISTS RECON_READER;
DROP DATABASE IF EXISTS RECON_DEMO;
DROP WAREHOUSE IF EXISTS RECON_WH;
```

An XSMALL warehouse that suspends after 60 seconds uses a small part of the trial credit for these runs.

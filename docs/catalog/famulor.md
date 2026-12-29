---
source:
documentation:
author: Famulor
tags:
  - wasm
  - community
---

# Famulor

[Famulor](https://www.famulor.io) is an AI voice and omnichannel agent platform (AgentOS) for automating inbound and outbound phone calls, campaigns, leads, bookings, and workflows.

The Famulor Wrapper is a WebAssembly (Wasm) foreign data wrapper that allows you to query your Famulor workspace data directly from PostgreSQL via the [Famulor API v1](https://docs.famulor.io). It is read-only.

This wrapper is [contributed and supported by Famulor](https://github.com/Famulor-SI/famulor-wasm-fdw).

## Available Versions

| Version | Wasm Package URL                                                                                  | Checksum | Required Wrappers Version |
| ------- | ------------------------------------------------------------------------------------------------- | -------- | ------------------------- |
| 0.1.0   | `https://github.com/Famulor-SI/famulor-wasm-fdw/releases/download/v0.1.0/famulor_fdw.wasm` | `35ed3d22a29d1fdc9e7f5846b18af4dd41e73b7f75bb758461f9f1614187a994` | >=0.5.0                   |

## Preparation

Before you can query Famulor, enable the Wrappers extension and store your Famulor API key in Postgres.

### Enable Wrappers

Make sure the `wrappers` extension is installed on your database:

```sql
create extension if not exists wrappers with schema extensions;
```

### Enable the Famulor Wrapper

Enable the Wasm foreign data wrapper:

```sql
create foreign data wrapper wasm_wrapper
  handler wasm_fdw_handler
  validator wasm_fdw_validator;
```

### Store your credentials (optional)

By default, Postgres stores FDW credentials inside `pg_catalog.pg_foreign_server` in plain text. Anyone with access to this table will be able to view these credentials. Wrappers is designed to work with [Vault](https://supabase.com/docs/guides/database/vault), which provides an additional level of security for storing credentials. We recommend using Vault to store your Famulor API key.

You can generate a Famulor API key (`fam_...`) in your [Famulor dashboard](https://app.famulor.io).

```sql
-- Save your Famulor API key in Vault
select vault.create_secret(
  '<Famulor API key>', -- fam_...
  'famulor_api_key',
  'Famulor API key for Wrappers'
);
```

### Connecting to Famulor

Provide Postgres with the credentials to access Famulor and any additional options using `create server`:

=== "With Vault"

    ```sql
    create server famulor_server
      foreign data wrapper wasm_wrapper
      options (
        fdw_package_url 'https://github.com/Famulor-SI/famulor-wasm-fdw/releases/download/v0.1.0/famulor_fdw.wasm',
        fdw_package_name 'famulor:famulor-fdw',
        fdw_package_version '0.1.0',
        fdw_package_checksum '35ed3d22a29d1fdc9e7f5846b18af4dd41e73b7f75bb758461f9f1614187a994',
        api_url 'https://app.famulor.io/api/v1', -- optional
        api_key_name 'famulor_api_key'           -- Vault secret name (or use api_key_id)
      );
    ```

=== "Without Vault"

    ```sql
    create server famulor_server
      foreign data wrapper wasm_wrapper
      options (
        fdw_package_url 'https://github.com/Famulor-SI/famulor-wasm-fdw/releases/download/v0.1.0/famulor_fdw.wasm',
        fdw_package_name 'famulor:famulor-fdw',
        fdw_package_version '0.1.0',
        fdw_package_checksum '35ed3d22a29d1fdc9e7f5846b18af4dd41e73b7f75bb758461f9f1614187a994',
        api_url 'https://app.famulor.io/api/v1', -- optional
        api_key '<Famulor API key>'
      );
    ```

### Create a schema

We recommend creating a dedicated schema to hold all Famulor foreign tables:

```sql
create schema if not exists famulor;
```

## Options

### Server options

- `api_url` - Famulor API v1 base URL, optional. Defaults to `https://app.famulor.io/api/v1`.
- `api_key_name` - Vault secret name storing the Famulor API key (recommended).
- `api_key_id` - Vault secret UUID storing the Famulor API key.
- `api_key` - Plaintext Famulor API key (for local development).
- `page_size` - Number of rows to fetch per paginated API request, optional. Defaults to `100` (range `1`–`100`).

### Foreign table options

- `object` - Famulor API v1 resource name, required. Supported values: `assistants`, `calls`, `campaigns`, `leads`, `phone_numbers`, `knowledge_bases`, `tools`, `webhooks`, `scheduled_callbacks`, `bookings`, `voices`, `balance`, `dashboards`.
- `rowid_column` - Primary key column name (typically `'id'`), optional.

## Entities

Use SQL [`import foreign schema`](https://www.postgresql.org/docs/current/sql-importforeignschema.html) to automatically create all Famulor foreign tables in the `famulor` schema:

```sql
-- Create all Famulor foreign tables
import foreign schema famulor from server famulor_server into famulor;

-- Or import only specific tables
import foreign schema famulor limit to (assistants, calls, leads, balance)
  from server famulor_server into famulor;
```

### Supported objects

| Object                | API Endpoint            | Select | Insert | Update | Delete | Pushed-down Filters                                           |
| --------------------- | ----------------------- | :----: | :----: | :----: | :----: | ------------------------------------------------------------- |
| `assistants`          | `/assistants`           |   ✅   |   ❌   |   ❌   |   ❌   | `id`                                                          |
| `calls`               | `/calls`                |   ✅   |   ❌   |   ❌   |   ❌   | `id`, `assistant_id`, `status`, `direction`, `lead_id`, `phone_number_id` |
| `campaigns`           | `/campaigns`            |   ✅   |   ❌   |   ❌   |   ❌   | `id`, `status`                                                |
| `leads`               | `/leads`                |   ✅   |   ❌   |   ❌   |   ❌   | `id`, `status`, `campaign_id`                                 |
| `phone_numbers`       | `/phone-numbers`        |   ✅   |   ❌   |   ❌   |   ❌   | `id`                                                          |
| `knowledge_bases`     | `/knowledge-bases`      |   ✅   |   ❌   |   ❌   |   ❌   | `id`                                                          |
| `tools`               | `/tools`                |   ✅   |   ❌   |   ❌   |   ❌   | `id`                                                          |
| `webhooks`            | `/webhooks`             |   ✅   |   ❌   |   ❌   |   ❌   | `id`                                                          |
| `scheduled_callbacks` | `/scheduled-callbacks`  |   ✅   |   ❌   |   ❌   |   ❌   | `id`                                                          |
| `bookings`            | `/bookings`             |   ✅   |   ❌   |   ❌   |   ❌   | `id`, `status`, `event_type_id`, `call_id`                    |
| `voices`              | `/voices`               |   ✅   |   ❌   |   ❌   |   ❌   | `id`, `language`, `gender`, `source`                          |
| `balance`             | `/balance`              |   ✅   |   ❌   |   ❌   |   ❌   | —                                                             |
| `dashboards`          | `/dashboards`           |   ✅   |   ❌   |   ❌   |   ❌   | `id`                                                          |

All foreign tables also support an optional `attrs jsonb` column containing the full raw JSON object returned by the Famulor API.

## Query Examples

### Recent completed calls by assistant

```sql
select
  a.name as assistant_name,
  count(*) as total_calls,
  round(avg(c.duration_sec), 1) as avg_duration_sec
from famulor.calls c
join famulor.assistants a on a.id = c.assistant_id
where c.status = 'completed'
group by a.name
order by total_calls desc;
```

### Check workspace credit balance

```sql
select minutes_balance, credits_balance, available_credits, currency
from famulor.balance;
```

### Look up a single call by ID

```sql
select id, direction, status, duration_sec, sentiment, summary
from famulor.calls
where id = '2db4e319-f27f-4d4f-b98c-218d52a21ce0';
```

## Resources

- [Famulor Website](https://www.famulor.io)
- [Famulor API Documentation](https://docs.famulor.io)
- [Famulor Open-Source Integrations](https://github.com/Famulor-SI)

---
source:
documentation:
author: shivaraj-arch
tags:
  - wasm
  - community
---

# CVE

[CVE](https://www.cve.org/) (Common Vulnerabilities and Exposures) is the public catalog of disclosed security vulnerabilities, enriched and published by the [NVD](https://nvd.nist.gov/) (National Vulnerability Database, maintained by NIST).

The CVE Wrapper is a WebAssembly(Wasm) foreign data wrapper which allows you to read live vulnerability data from the NVD CVE API 2.0 for use within your Postgres database. You can query CVEs — severity, CVSS score, descriptions and dates — in plain SQL and join them against your own tables (asset inventories, dependency lists, SBOMs).

This wrapper is [contributed and supported by shivaraj-arch](https://github.com/shivaraj-arch/cve-fdw).

## Available Versions

| Version | Wasm Package URL                                                                            | Checksum                                                           | Required Wrappers Version |
| ------- | ------------------------------------------------------------------------------------------- | ----------------------------------------------------------------- | ------------------------- |
| 0.1.0   | `https://github.com/shivaraj-arch/cve-fdw/releases/download/v0.1.0/cve_fdw.wasm`            | `82f9744bfeeca62bf06f015c4be3667f1a6029758c39528a04dbea187a547c2a` | >=0.4.1                   |

## Preparation

Before you can query CVE data, you need to enable the Wrappers extension and (optionally) store your NVD API key in Postgres.

### Enable Wrappers

Make sure the `wrappers` extension is installed on your database:

```sql
create extension if not exists wrappers with schema extensions;
```

### Enable the CVE Wrapper

Enable the Wasm foreign data wrapper:

```sql
create foreign data wrapper wasm_wrapper
  handler wasm_fdw_handler
  validator wasm_fdw_validator;
```

### Store your credentials (optional)

The NVD CVE API is public and works without authentication. An API key is optional — it only raises the rate limit from 5 to 50 requests per 30 seconds. If you have one, we recommend storing it in [Vault](https://supabase.com/docs/guides/database/vault) rather than in plain text.

```sql
-- Save your NVD API key in Vault and retrieve the created `key_id`
select vault.create_secret(
  '<NVD API key>', -- NVD API key
  'nvd',
  'NVD API key for Wrappers'
);
```

### Connecting to NVD

We provide Postgres with the Wasm package metadata and any options using the `create server` command:

=== "With Vault"

    ```sql
    create server nvd_server
      foreign data wrapper wasm_wrapper
      options (
        fdw_package_url 'https://github.com/shivaraj-arch/cve-fdw/releases/download/v0.1.0/cve_fdw.wasm',
        fdw_package_name 'shivaraj-arch:cve-fdw',
        fdw_package_version '0.1.0',
        fdw_package_checksum '82f9744bfeeca62bf06f015c4be3667f1a6029758c39528a04dbea187a547c2a',
        api_url 'https://services.nvd.nist.gov/rest/json/cves/2.0',  -- optional
        api_key_id '<key_ID>'  -- The Key ID from above, optional
      );
    ```

=== "Without Vault"

    ```sql
    create server nvd_server
      foreign data wrapper wasm_wrapper
      options (
        fdw_package_url 'https://github.com/shivaraj-arch/cve-fdw/releases/download/v0.1.0/cve_fdw.wasm',
        fdw_package_name 'shivaraj-arch:cve-fdw',
        fdw_package_version '0.1.0',
        fdw_package_checksum '82f9744bfeeca62bf06f015c4be3667f1a6029758c39528a04dbea187a547c2a',
        api_url 'https://services.nvd.nist.gov/rest/json/cves/2.0',  -- optional
        api_key '<NVD API key>'  -- optional
      );
    ```

Note the `fdw_package_*` options are required, which specify the Wasm package metadata. You can get the available package version list from [above](#available-versions).

### Create a schema

We recommend creating a schema to hold all the foreign tables:

```sql
create schema if not exists cve;
```

## Options

The full list of foreign table options are below. Each option maps to a parameter of the [NVD CVE API 2.0](https://nvd.nist.gov/developers/vulnerabilities); all are optional.

- `results_per_page` - number of records to return, maps to `resultsPerPage` (max 2000).
- `start_index` - offset for paging, maps to `startIndex`.
- `cve_id` - fetch a single CVE, maps to `cveId`.
- `keyword` - full-text search, maps to `keywordSearch`.
- `cvss_v3_severity` - filter by CVSS v3 severity (`LOW`/`MEDIUM`/`HIGH`/`CRITICAL`), maps to `cvssV3Severity`.
- `cvss_v4_severity` - filter by CVSS v4 severity, maps to `cvssV4Severity`.
- `pub_start_date` / `pub_end_date` - published date range (ISO-8601), maps to `pubStartDate` / `pubEndDate`.
- `last_mod_start_date` / `last_mod_end_date` - last-modified date range, maps to `lastModStartDate` / `lastModEndDate`.

## Entities

### CVEs

This is the vulnerability records provided by the NVD CVE API.

Ref: [NVD API docs](https://nvd.nist.gov/developers/vulnerabilities)

#### Operations

| Object | Select | Insert | Update | Delete | Truncate |
| ------ | :----: | :----: | :----: | :----: | :------: |
| cves   |   ✅   |   ❌   |   ❌   |   ❌   |    ❌    |

#### Usage

```sql
create foreign table cve.cves (
  cve_id            text,
  source_identifier text,
  vuln_status       text,
  description       text,
  severity          text,
  score             numeric,
  published         text,
  last_modified     text,
  raw               jsonb
)
  server nvd_server
  options (
    results_per_page '20'
  );
```

#### Notes

- `severity` and `score` are taken from the primary CVSS metric, preferring newer versions (v4.0 → v3.1 → v3.0 → v2).
- `raw` contains the complete `cve` object in JSON format; you can extract any additional attribute from it (e.g. `raw->'metrics'`, `raw->'weaknesses'`, `raw->'references'`).
- `published` and `last_modified` are returned as text because NVD timestamps omit a timezone.

## Supported Data Types

| Postgres Data Type | NVD Data Type |
| ------------------ | ------------- |
| text               | String        |
| numeric            | Number        |
| jsonb              | Json          |

## Query Pushdown Support

This FDW does not support `where` clause pushdown in v0.1. Filter the result set server-side using the foreign table options above (for example `cvss_v3_severity`, `keyword`, `cve_id`, or the date-range options).

## Limitations

This section describes important limitations and considerations when using this FDW:

- Returns a single page of results per scan (no automatic pagination beyond `results_per_page`).
- No `where` clause pushdown yet — use the table options to filter.
- `published` / `last_modified` are text (NVD timestamps omit a timezone).
- Subject to NVD rate limits (5 requests / 30s without an API key, 50 with one).
- Materialized views using these foreign tables may fail during logical backups.

## Examples

Below are some examples on how to use the CVE foreign tables.

### Critical vulnerabilities

```sql
create foreign table cve.critical (
  cve_id text, severity text, score numeric, published text, description text
)
  server nvd_server
  options (
    cvss_v3_severity 'CRITICAL',
    results_per_page '50'
  );

select cve_id, score, description from cve.critical;
```

### Look up a single CVE

```sql
create foreign table cve.one (
  cve_id text, severity text, score numeric, published text, description text
)
  server nvd_server
  options (
    cve_id 'CVE-2021-44228'  -- Log4Shell
  );

select cve_id, severity, score, published from cve.one;
```

### Extract JSON attributes from `raw`

```sql
select cve_id,
       raw->'metrics'->'cvssMetricV31'->0->'cvssData'->>'vectorString' as cvss_vector
from cve.cves;
```

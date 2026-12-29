use std::collections::HashMap;

use supabase_wrappers::prelude::*;

use super::{DuckdbFdwError, DuckdbFdwResult, duckdb_fdw::DuckDBCellFormatter};

type ServerOptions = HashMap<String, String>;

pub(super) enum ServerType {
    // S3 compatible storage
    S3,
    R2,

    // generic Iceberg services
    Iceberg,

    // specific Iceberg services
    S3Tables,
    R2Catalog,
    Polaris,
    Lakekeeper,

    // SQL-like Remotes
    MotherDuck,
}

impl ServerType {
    pub(super) fn new(svr_opts: &ServerOptions) -> DuckdbFdwResult<Self> {
        let svr_type = require_option("type", svr_opts)?;
        let ret = match svr_type {
            "s3" => Self::S3,
            "r2" => Self::R2,
            "iceberg" => Self::Iceberg,
            "s3_tables" => Self::S3Tables,
            "r2_catalog" => Self::R2Catalog,
            "polaris" => Self::Polaris,
            "lakekeeper" => Self::Lakekeeper,
            "md" => Self::MotherDuck,
            _ => return Err(DuckdbFdwError::InvalidServerType(svr_type.to_owned())),
        };
        Ok(ret)
    }

    pub(super) fn as_str(&self) -> &'static str {
        match self {
            Self::S3 => "s3",
            Self::R2 => "r2",
            Self::Iceberg => "iceberg",
            Self::S3Tables => "s3_tables",
            Self::R2Catalog => "r2_catalog",
            Self::Polaris => "polaris",
            Self::Lakekeeper => "lakekeeper",
            Self::MotherDuck => "md",
        }
    }

    pub(super) fn is_iceberg(&self) -> bool {
        matches!(
            self,
            Self::Iceberg | Self::S3Tables | Self::R2Catalog | Self::Polaris | Self::Lakekeeper
        )
    }

    pub(super) fn is_sql_like(&self) -> bool {
        matches!(self, Self::MotherDuck)
    }

    // Settings that must be applied before anything else in the init batch.
    // Loading an extension initializes the secret manager, and DuckDB refuses to
    // change secret manager settings afterwards.
    pub(super) fn get_presettings_sql(&self) -> &'static str {
        match self {
            // MotherDuck manages its own credentials and creates no DuckDB secret.
            Self::MotherDuck => "",
            // Keep secrets in memory only. Required since DuckDB 1.5, where the
            // secret manager lazily initializes its on-disk storage: without this,
            // 'create secret' fails once 'disabled_filesystems' has been set.
            _ => "set allow_persistent_secrets=false;",
        }
    }

    // All extensions need to be loaded explicitly, since relying on DuckDB's autoloading is blocked
    // when filesystem access is not allowed.
    pub(super) fn get_duckdb_extension_sql(&self) -> &'static str {
        match self {
            Self::Iceberg | Self::S3Tables | Self::R2Catalog | Self::Polaris | Self::Lakekeeper => {
                "install httpfs;load httpfs;install iceberg;load iceberg;"
            }
            Self::MotherDuck => "install md;load md;",
            _ => "install httpfs;load httpfs;",
        }
    }

    fn allowed_secret_params(&self) -> Vec<&'static str> {
        match self {
            // ref: https://duckdb.org/docs/stable/core_extensions/httpfs/s3api.html#overview-of-s3-secret-parameters
            Self::S3 | Self::S3Tables => vec![
                "endpoint",
                "key_id",
                "region",
                "secret",
                "session_token",
                "url_compatibility_mode",
                "url_style",
                "use_ssl",
                "account_id",
                "kms_key_id",
            ],
            // ref: https://duckdb.org/docs/stable/guides/network_cloud_storage/cloudflare_r2_import.html
            Self::R2 => vec!["key_id", "secret", "account_id"],
            // ref: https://duckdb.org/docs/stable/core_extensions/iceberg/iceberg_rest_catalogs
            Self::Iceberg | Self::R2Catalog | Self::Polaris | Self::Lakekeeper => vec![
                "client_id",
                "client_secret",
                "token",
                "oauth2_scope",
                "oauth2_server_uri",
            ],
            Self::MotherDuck => vec![],
        }
    }

    // pick up selected parameters from server options,
    // and form them into a comma-separated string
    fn format_options(&self, svr_opts: &ServerOptions, param_list: &[&str]) -> String {
        svr_opts
            .iter()
            .map(|(k, v)| {
                // get decrypted text from options with 'vault_' prefix
                let value = if k.starts_with("vault_") {
                    get_vault_secret(v).unwrap_or_default()
                } else {
                    v.clone()
                };
                let key = k.strip_prefix("vault_").unwrap_or(k).to_string();
                (key, value)
            })
            .filter(|(k, _)| param_list.contains(&k.as_str()))
            .map(|(k, v)| format!("{} '{}'", k, DuckDBCellFormatter.sanitize(&v)))
            .collect::<Vec<_>>()
            .join(",")
    }

    // make 'create secret' sql for DuckDB from server options
    pub(super) fn get_create_secret_sql(&self, svr_opts: &ServerOptions) -> String {
        let secrets: Vec<(&str, Vec<&str>)> = match self {
            Self::S3 | Self::S3Tables => vec![("s3", self.allowed_secret_params())],
            Self::R2 => vec![("r2", self.allowed_secret_params())],

            // note: for generic Iceberg, we only support S3 compatible storage for now,
            // so we need to create 2 secrets: one for S3 and one for Iceberg
            Self::Iceberg => {
                vec![
                    ("s3", Self::S3.allowed_secret_params()),
                    ("iceberg", self.allowed_secret_params()),
                ]
            }

            Self::R2Catalog | Self::Polaris | Self::Lakekeeper => {
                vec![("iceberg", self.allowed_secret_params())]
            }

            _ => vec![],
        };

        let mut ret = String::default();
        for (typ, params) in secrets {
            let opts = self.format_options(svr_opts, &params);
            ret.push_str(&format!("create or replace secret (type {typ}, {opts});"));
        }

        ret
    }

    pub(super) fn get_settings_sql(&self, svr_opts: &ServerOptions) -> DuckdbFdwResult<String> {
        self.get_settings_sql_with_vault(svr_opts, get_vault_secret)
    }

    fn get_settings_sql_with_vault(
        &self,
        svr_opts: &ServerOptions,
        vault_lookup: impl FnOnce(&str) -> Option<String>,
    ) -> DuckdbFdwResult<String> {
        let settings: Vec<(&str, String)> = match self {
            Self::MotherDuck => {
                let token = if let Some(vault_token_id) = svr_opts.get("vault_motherduck_token") {
                    vault_lookup(vault_token_id)
                        .ok_or_else(|| DuckdbFdwError::SecretNotFound(vault_token_id.clone()))?
                } else {
                    require_option("motherduck_token", svr_opts)?.to_string()
                };

                let sanitized_token = format!("'{}'", DuckDBCellFormatter.sanitize(&token));
                vec![
                    ("motherduck_token", sanitized_token),
                    ("motherduck_attach_mode", "'single'".to_string()),
                    ("allow_community_extensions", "false".to_string()),
                    // Has the same effect as below, disables the local filesystem and locks the config.
                    ("motherduck_saas_mode", "true".to_string()),
                ]
            }
            _ => {
                // security tips: https://duckdb.org/docs/stable/operations_manual/securing_duckdb/overview
                vec![
                    ("disabled_filesystems", "'LocalFileSystem'".to_string()),
                    ("allow_community_extensions", "false".to_string()),
                    ("lock_configuration", "true".to_string()),
                ]
            }
        };
        let mut ret = String::default();
        for (key, value) in settings {
            ret.push_str(&format!("set {key}={value};"));
        }

        Ok(ret)
    }

    pub(super) fn get_attach_sql(&self, svr_opts: &ServerOptions) -> DuckdbFdwResult<String> {
        let ret = match self {
            Self::S3Tables => {
                let arn = require_option("s3_tables_arn", svr_opts)?;
                let db_name = self.as_str();
                format!(
                    "
                    attach '{arn}' as {db_name} (
                        type iceberg,
                        endpoint_type s3_tables
                    );"
                )
            }
            Self::Iceberg | Self::R2Catalog | Self::Polaris | Self::Lakekeeper => {
                // ref: https://duckdb.org/docs/stable/core_extensions/iceberg/iceberg_rest_catalogs#specific-catalog-examples
                let warehouse = require_option("warehouse", svr_opts)?;
                let catalog_uri = require_option("catalog_uri", svr_opts)?;
                let db_name = self.as_str();
                format!(
                    "
                    attach '{warehouse}' as {db_name} (
                        type iceberg,
                        endpoint '{catalog_uri}'
                    );"
                )
            }
            Self::MotherDuck => {
                let database = DuckDBCellFormatter.sanitize(require_option("database", svr_opts)?);
                let db_name = self.as_str();
                format!("attach 'md:{database}' as {db_name};")
            }
            _ => String::default(),
        };
        Ok(ret)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fdw::duckdb_fdw::duckdb_fdw::DuckdbFdw;

    #[test]
    fn test_motherduck_direct_token_escapes_single_quotes() {
        let mut opts = HashMap::new();
        opts.insert("motherduck_token".to_string(), "tok'en".to_string());

        let sql = ServerType::MotherDuck
            .get_settings_sql_with_vault(&opts, |_| panic!("vault_lookup should not be called"))
            .expect("direct token should succeed");

        assert!(
            sql.contains("set motherduck_token='tok''en';"),
            "unexpected sql: {sql}"
        );
    }

    #[test]
    fn test_motherduck_missing_token_returns_options_error() {
        let opts = HashMap::new();

        let err = ServerType::MotherDuck
            .get_settings_sql_with_vault(&opts, |_| panic!("vault_lookup should not be called"))
            .unwrap_err();

        match err {
            DuckdbFdwError::Options(OptionsError::OptionNameNotFound(opt)) => {
                assert_eq!(opt, "motherduck_token");
            }
            other => panic!("expected OptionNameNotFound(motherduck_token), got: {other:?}"),
        }
    }

    #[test]
    fn test_motherduck_vault_token_missing_returns_secret_not_found() {
        let mut opts = HashMap::new();
        opts.insert(
            "vault_motherduck_token".to_string(),
            "missing-secret-id".to_string(),
        );

        let err = ServerType::MotherDuck
            .get_settings_sql_with_vault(&opts, |id| {
                assert_eq!(id, "missing-secret-id");
                None
            })
            .unwrap_err();

        match err {
            DuckdbFdwError::SecretNotFound(id) => {
                assert_eq!(id, "missing-secret-id");
            }
            other => panic!("expected SecretNotFound, got: {other:?}"),
        }
    }

    #[test]
    fn test_motherduck_vault_token_resolved() {
        let mut opts = HashMap::new();
        opts.insert(
            "vault_motherduck_token".to_string(),
            "valid-secret-id".to_string(),
        );

        let sql = ServerType::MotherDuck
            .get_settings_sql_with_vault(&opts, |id| {
                assert_eq!(id, "valid-secret-id");
                Some("vault_secret".to_string())
            })
            .expect("vault token should succeed");

        assert!(
            sql.contains("set motherduck_token='vault_secret';"),
            "unexpected sql: {sql}"
        );
    }

    #[test]
    fn test_motherduck_validator_server_options() {
        let missing_db = vec![
            Some("type=md".to_string()),
            Some("motherduck_token=tok".to_string()),
        ];
        assert!(
            DuckdbFdw::validator(missing_db, Some(FOREIGN_SERVER_RELATION_ID)).is_err(),
            "should reject missing database"
        );

        let missing_token = vec![
            Some("type=md".to_string()),
            Some("database=my_db".to_string()),
        ];
        assert!(
            DuckdbFdw::validator(missing_token, Some(FOREIGN_SERVER_RELATION_ID)).is_err(),
            "should reject missing token options"
        );

        let direct_token = vec![
            Some("type=md".to_string()),
            Some("database=my_db".to_string()),
            Some("motherduck_token=tok".to_string()),
        ];
        assert!(
            DuckdbFdw::validator(direct_token, Some(FOREIGN_SERVER_RELATION_ID)).is_ok(),
            "should accept database + motherduck_token"
        );

        let vault_token = vec![
            Some("type=md".to_string()),
            Some("database=my_db".to_string()),
            Some("vault_motherduck_token=secret_id".to_string()),
        ];
        assert!(
            DuckdbFdw::validator(vault_token, Some(FOREIGN_SERVER_RELATION_ID)).is_ok(),
            "should accept database + vault_motherduck_token"
        );
    }
}

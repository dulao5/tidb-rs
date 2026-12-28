//! Statements that can carry a credential are logged with their literals hidden when they fail,
//! whatever `tidb_redact_log` is (ruling R119).

use tidb_parser::{failed_stmt_redact_mode, normalize_bytes};

fn logged(sql: &str, redact: &str) -> String {
    normalize_bytes(
        sql.as_bytes(),
        failed_stmt_redact_mode(sql.as_bytes(), redact),
    )
}

#[test]
fn credentials_are_hidden() {
    for sql in [
        "CREATE USER u IDENTIFIED BY 'SECRET'",
        "create user if not exists 'u'@'%' identified with 'tidb_sm3_password' by \"SECRET\"",
        "/* c */ ALTER USER u IDENTIFIED BY 'SECRET'",
        "ALTER USER USER() IDENTIFIED BY 'SECRET'",
        "GRANT SELECT ON *.* TO u IDENTIFIED BY 'SECRET'",
        "SET PASSWORD = 'SECRET'",
        "SET PASSWORD FOR u = PASSWORD('SECRET')",
        "SET TiDB_Cloud_Storage_URI = 's3://b/p?access-key=SECRET'",
        "SET @@GLOBAL.tidb_cloud_storage_uri = 's3://b/p?access-key=SECRET'",
        "SET GLOBAL `tidb_cloud_storage_uri` = 's3://b/p?access-key=SECRET'",
        "SET @x = 1, @@global.tidb_exp_embed_openai_api_key = 'SECRET'",
        "SET GLOBAL authentication_ldap_sasl_bind_root_pwd = 'SECRET'",
        "SET @@GLOBAL.Authentication_LDAP_Simple_Bind_Root_Pwd = 'SECRET'",
        "IMPORT INTO t FROM 's3://b/p?access-key=SECRET'",
        "EXPLAIN IMPORT INTO t FROM 's3://b/p?access-key=SECRET'",
        "LOAD DATA INFILE 's3://b/p?access-key=SECRET' INTO TABLE t",
        "BACKUP DATABASE * TO 's3://b/p?access-key=SECRET'",
        "RESTORE DATABASE * FROM 's3://b/p?access-key=SECRET'",
        "SHOW BACKUP LOGS METADATA FROM 's3://b/p?access-key=SECRET'",
        "SELECT * FROM t INTO OUTFILE 's3://b/p?access-key=SECRET'",
        "PREPARE s FROM 'CREATE USER u IDENTIFIED BY \"SECRET\"'",
        "SELECT 1; CREATE USER u IDENTIFIED BY 'SECRET'",
        // Statements that do not parse.
        "CREATE USER u IDENTIFED BY 'SECRET'",
        "CREATE USER u IDENTIFIED BY 'SECRET",
        "SET PASSWORD FOR u 'SECRET'",
    ] {
        for redact in ["", "OFF", "MARKER", "ON"] {
            let got = logged(sql, redact);
            assert!(!got.contains("SECRET"), "{redact:?} {sql}\n -> {got}");
            assert!(!got.is_empty(), "{redact:?} {sql}");
        }
    }
}

#[test]
fn other_statements_follow_tidb_redact_log() {
    for sql in [
        "SELECT 'x' FROM t WHERE password = 'y'",
        "SELECT * FROM user WHERE a = 'create user'",
        "SET sql_mode = 'ANSI'",
        "SET @a = 'password'",
        "CREATE TABLE t (a INT DEFAULT '1')",
        "ALTER TABLE t COMMENT = 'x'",
        "INSERT INTO t VALUES ('set password')",
        "",
    ] {
        for redact in ["", "OFF", "MARKER", "ON"] {
            assert_eq!(
                failed_stmt_redact_mode(sql.as_bytes(), redact),
                redact,
                "{sql}"
            );
        }
    }
}

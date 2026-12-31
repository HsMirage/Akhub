//! SQLite 持久层：连接池、结构初始化与仓储访问。

pub mod config;
mod cost_days;
pub(crate) mod earnings;
pub mod store;
pub(crate) mod traffic;

use std::path::Path;
use std::str::FromStr as _;

use anyhow::{Context, Result};
use sqlx::Acquire as _;
use sqlx::SqlitePool;
use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};

pub use config::ConfigTx;
pub use store::Store;

const SCHEMA: &str = include_str!("schema.sql");

/// 当前二进制认识的数据库结构版本（§20.1、§27）。
///
/// `schema.sql` 就是这个版本的完整结构：新库直接按它建，已有的库只接受
/// **上一个版本**（v25，对应 v1.1.41），由 [`migrate_v25_to_v26`] 一步升上来。
/// 更老的库拒绝打开——先用 v1.1.41 把它升到 v25。用**更新的** Akhub 写出的
/// 数据库同样拒绝：宁可起不来，也不要在不认识的结构上写坏数据。
///
/// v26：账号随分组删除改为回到"未分配"（外键 SET NULL）；删掉凭据镜像
/// `upstream_secrets.api_key`、上游类型、目标的隐藏原名与优先级覆盖、目录行的
/// 隐藏原名、逻辑模型来源、旧别名表与分钟级性能聚合表；目录行补"管理员停用过"
/// `excluded`。
///
/// v27：`target_perf_snapshot` 新增 `perf_weight`、`last_success_at`、
/// `first_token_dev_ms` 与 `total_dev_ms`。
///
/// v28：清理冗余索引 `idx_attempts_request` 与无效 4 列索引
/// `idx_records_target_dimension`，新增 `idx_records_target_started`、
/// 覆盖索引 `idx_records_started_summary` 与 `idx_records_account_model_started`。
///
/// v29：`upstream_accounts` 新增分组备用账号标记 `is_backup`。
///
/// v30：新增统一异步资源定位表 `upstream_resources` 与 `image_tasks` 组合查询索引。
///
/// v31：`account_models` 新增按次计费基准价列 `upstream_call_price` / `manual_call_price`，
/// `request_records` 新增按次计费反事实记录列 `effective_call_price` / `cheapest_call_price` /
/// `dearest_call_price`。
///
/// v32：`upstream_accounts` 与 `account_models` 新增媒体端点能力声明列 `media_capabilities`。
///
/// v33：`groups` 新增下游定价门控列，`account_models` 新增上游完整价格报价列。
///
/// v34：新增 `sub2api_sites` 表，保存 Sub2API 站点级登录会话凭据以支持受保护模型广场自动续期拉取。
///
/// v35：`groups` 新增 `call_price_limit` / `per_call_lowest_price_first`，`logical_models` 新增
/// `call_price_limit`，`account_models` 新增 `upstream_call_price_tiers` / `upstream_video_price` /
/// `upstream_video_price_tiers`。
///
/// v36：`account_models` 新增手动 Token 基准单价覆盖列 `manual_input_price` / `manual_output_price` /
/// `manual_cache_read_price` / `manual_cache_write_price`（USD/MTok 定点 10^6，未乘账号倍率）。
///
/// v37：`sub2api_sites` 新增 `alias_urls` 列（JSON 数组），保存自动发现或管理员显式关联的推理域名
/// （如 `edge.example.top → panel.example.cc`、`api.example.com → example.com`），供账号拉价时复用同一站点会话。
pub const SCHEMA_VERSION: i64 = 37;

/// 能直接升级到 [`SCHEMA_VERSION`] 的最老版本。
const OLDEST_UPGRADABLE: i64 = 25;

/// 打开（必要时创建）数据目录中的 SQLite 数据库并返回独立的写池与只读池。
///
/// 读写分离避免管理台大窗口聚合查询（概览/成本/请求筛选）挤占请求落盘、
/// 配置写入与 `/health/ready` 的连接槽位。
pub async fn open_pools(data_dir: &Path) -> Result<(SqlitePool, SqlitePool)> {
    std::fs::create_dir_all(data_dir)
        .with_context(|| format!("创建数据目录失败：{}", data_dir.display()))?;
    restrict_dir_to_owner(data_dir);
    let db_path = data_dir.join("akhub.sqlite");
    let dsn = format!("sqlite://{}", db_path.display());

    let writer_options = SqliteConnectOptions::from_str(&dsn)?
        .create_if_missing(true)
        .journal_mode(sqlx::sqlite::SqliteJournalMode::Wal)
        .synchronous(sqlx::sqlite::SqliteSynchronous::Normal)
        .busy_timeout(std::time::Duration::from_secs(8))
        .foreign_keys(true)
        .pragma("journal_size_limit", (64 * 1024 * 1024).to_string())
        // 放宽自动 checkpoint 阈值至 4000 页（约 16 MiB，远低于 64 MiB WAL 上限），
        // 让高频修改的热点索引页在 WAL 内充分合并后再刷回主库，大幅压降写放大。
        .pragma("wal_autocheckpoint", "4000")
        // SQLite 的 cache_size 按连接私有分配；已启用 256 MiB 共享 mmap 页缓存，
        // 写连接配 16 MiB、只读连接配 8 MiB 并回收闲置连接，避免 8 条连接各自
        // 独占 64 MiB 把常驻堆拉高到 500+ MiB。
        .pragma("cache_size", "-16000")
        .pragma("temp_store", "MEMORY")
        .pragma("mmap_size", (256 * 1024 * 1024).to_string())
        .auto_vacuum(sqlx::sqlite::SqliteAutoVacuum::Incremental);

    let writer = SqlitePoolOptions::new()
        .max_connections(2)
        .idle_timeout(std::time::Duration::from_secs(120))
        .acquire_timeout(std::time::Duration::from_secs(8))
        .connect_lazy_with(writer_options);

    prepare_schema(&writer).await?;
    restrict_to_owner(&db_path);

    let reader_options = SqliteConnectOptions::from_str(&dsn)?
        .read_only(true)
        .busy_timeout(std::time::Duration::from_secs(5))
        .foreign_keys(true)
        .pragma("query_only", "ON")
        .pragma("cache_size", "-8000")
        .pragma("temp_store", "MEMORY")
        .pragma("mmap_size", (256 * 1024 * 1024).to_string());

    let reader = SqlitePoolOptions::new()
        .max_connections(6)
        .idle_timeout(std::time::Duration::from_secs(120))
        .acquire_timeout(std::time::Duration::from_secs(5))
        .connect_lazy_with(reader_options);

    Ok((writer, reader))
}

/// 打开（必要时创建）数据目录中的 SQLite 数据库并初始化结构（兼容旧单池调用方）。
pub async fn open(data_dir: &Path) -> Result<SqlitePool> {
    let (writer, _reader) = open_pools(data_dir).await?;
    Ok(writer)
}

/// 把数据库文件权限收紧到 0600（非 Unix 平台静默跳过）。
fn restrict_to_owner(path: &Path) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        if let Err(error) = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)) {
            tracing::warn!(%error, path = %path.display(), "收紧数据库文件权限失败");
        }
    }
    #[cfg(not(unix))]
    {
        let _ = path;
    }
}

/// 把数据目录权限收紧到 0700（非 Unix 平台静默跳过）。
///
/// 这样即使 WAL/SHM 由 SQLite 按默认 umask 创建，也不会被同机其他用户读到。
fn restrict_dir_to_owner(dir: &Path) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        if let Err(error) = std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700)) {
            tracing::warn!(%error, path = %dir.display(), "收紧数据目录权限失败");
        }
    }
    #[cfg(not(unix))]
    {
        let _ = dir;
    }
}

/// 读结构版本、必要时迁移，再确保全部表与索引存在。
///
/// 顺序有讲究：先迁移、后执行 `schema.sql`。`schema.sql` 描述的是**新**结构，
/// 对一个还停在旧结构的库先执行它，任何引用新列的索引都会失败。
async fn prepare_schema(pool: &SqlitePool) -> Result<()> {
    match stored_schema_version(pool).await? {
        // 全新的库：建表与写版本放在同一个事务里，不会留下"有表没版本"的半截库。
        None => {
            let mut tx = pool.begin().await?;
            sqlx::raw_sql(SCHEMA)
                .execute(&mut *tx)
                .await
                .context("初始化数据库结构失败")?;
            write_schema_version(&mut tx).await?;
            tx.commit().await?;
            return Ok(());
        }
        Some(version) if version > SCHEMA_VERSION => anyhow::bail!(
            "数据库结构版本 {version} 比当前二进制认识的 {SCHEMA_VERSION} 新：\
             请先升级 Akhub，不要用旧版本打开新数据库"
        ),
        Some(version) if version < OLDEST_UPGRADABLE => anyhow::bail!(
            "数据库结构版本 {version} 太旧，本版本只能从 v{OLDEST_UPGRADABLE} 升级：\
             请先升级到 v1.1.41 再升级"
        ),
        Some(version) if version < SCHEMA_VERSION => {
            if version < 26 {
                migrate_v25_to_v26(pool).await?;
            }
            if version < 27 {
                migrate_v26_to_v27(pool).await?;
            }
            if version < 28 {
                migrate_v27_to_v28(pool).await?;
            }
            if version < 29 {
                migrate_v28_to_v29(pool).await?;
            }
            if version < 30 {
                migrate_v29_to_v30(pool).await?;
            }
            if version < 31 {
                migrate_v30_to_v31(pool).await?;
            }
            if version < 32 {
                migrate_v31_to_v32(pool).await?;
            }
            if version < 33 {
                migrate_v32_to_v33(pool).await?;
            }
            if version < 34 {
                migrate_v33_to_v34(pool).await?;
            }
            if version < 35 {
                migrate_v34_to_v35(pool).await?;
            }
            if version < 36 {
                migrate_v35_to_v36(pool).await?;
            }
            if version < 37 {
                migrate_v36_to_v37(pool).await?;
            }
        }
        Some(_) => {}
    }
    apply_schema(pool).await
}

/// 库里记录的结构版本；`None` 表示这是一个还没有任何表的新库。
async fn stored_schema_version(pool: &SqlitePool) -> Result<Option<i64>> {
    let has_settings: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'app_settings')",
    )
    .fetch_one(pool)
    .await
    .context("读取数据库结构失败")?;
    if !has_settings {
        return Ok(None);
    }
    let stored: Option<String> =
        sqlx::query_scalar("SELECT value FROM app_settings WHERE key = 'schema_version'")
            .fetch_optional(pool)
            .await?;
    // 有表却没有版本行，只可能是很早期的库：按 0 处理，交给"太旧"分支。
    Ok(Some(
        stored.as_deref().and_then(|v| v.parse().ok()).unwrap_or(0),
    ))
}

async fn write_schema_version(conn: &mut sqlx::SqliteConnection) -> Result<()> {
    write_schema_version_of(conn, SCHEMA_VERSION).await
}

async fn write_schema_version_of(conn: &mut sqlx::SqliteConnection, version: i64) -> Result<()> {
    sqlx::query(
        "INSERT INTO app_settings (key, value, updated_at) VALUES ('schema_version', ?, ?)
         ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at",
    )
    .bind(version.to_string())
    .bind(now_unix())
    .execute(conn)
    .await
    .context("写入结构版本失败")?;
    Ok(())
}

/// v25 → v26 的全部语句，按顺序执行（说明见 [`migrate_v25_to_v26`]）。
const V26_STATEMENTS: &[(&str, &str)] = &[
    (
        "CREATE TABLE upstream_accounts_v26 (
            id                    TEXT PRIMARY KEY,
            group_id              TEXT REFERENCES groups(id) ON DELETE SET NULL,
            name                  TEXT NOT NULL,
            base_url              TEXT NOT NULL,
            preferred_protocol    TEXT NOT NULL,
            adaptive_protocol     INTEGER NOT NULL,
            default_priority      INTEGER NOT NULL,
            calibration           INTEGER NOT NULL,
            multiplier_mode       TEXT NOT NULL,
            manual_multiplier     INTEGER NOT NULL,
            new_api_user_id       TEXT,
            new_api_group         TEXT,
            limit_rpm             INTEGER,
            limit_tpm             INTEGER,
            limit_concurrency     INTEGER,
            allow_private_network INTEGER NOT NULL,
            enabled               INTEGER NOT NULL,
            auto_sync             INTEGER NOT NULL DEFAULT 0,
            hide_original         INTEGER NOT NULL DEFAULT 0,
            model_synced_at       INTEGER,
            created_at            INTEGER NOT NULL
        )",
        "建新账号表",
    ),
    (
        "INSERT INTO upstream_accounts_v26
            (id, group_id, name, base_url, preferred_protocol, adaptive_protocol,
             default_priority, calibration, multiplier_mode, manual_multiplier,
             new_api_user_id, new_api_group, limit_rpm, limit_tpm, limit_concurrency,
             allow_private_network, enabled, auto_sync, hide_original,
             model_synced_at, created_at)
         SELECT id, group_id, name, base_url, preferred_protocol, adaptive_protocol,
                default_priority, calibration, multiplier_mode, manual_multiplier,
                new_api_user_id, new_api_group, limit_rpm, limit_tpm, limit_concurrency,
                allow_private_network, enabled, auto_sync, hide_original,
                model_synced_at, created_at
           FROM upstream_accounts",
        "拷贝账号",
    ),
    ("DROP TABLE upstream_accounts", "删除旧账号表"),
    (
        "ALTER TABLE upstream_accounts_v26 RENAME TO upstream_accounts",
        "账号表换名",
    ),
    (
        "CREATE INDEX IF NOT EXISTS idx_accounts_group ON upstream_accounts(group_id)",
        "重建账号分组索引",
    ),
    (
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_accounts_group_name
            ON upstream_accounts(group_id, name) WHERE group_id IS NOT NULL",
        "重建账号重名索引",
    ),
    // Key 池早已是唯一真相；镜像列在池被清空时也不会跟着清，留着只会让
    // "拉取模型"之类的旁路读到一把已经删掉的 Key。
    (
        "ALTER TABLE upstream_secrets DROP COLUMN api_key",
        "删除凭据镜像",
    ),
    (
        "ALTER TABLE upstream_secrets DROP COLUMN keys_migrated",
        "删除 Key 池迁移标记",
    ),
    (
        "ALTER TABLE dispatch_targets DROP COLUMN hide_original",
        "删除目标隐藏原名",
    ),
    (
        "ALTER TABLE dispatch_targets DROP COLUMN priority_override",
        "删除目标优先级覆盖",
    ),
    (
        "ALTER TABLE account_models DROP COLUMN hide_original",
        "删除目录行隐藏原名",
    ),
    // 老库无从知道哪些未启用的行是管理员亲手停用的，一律当作"没碰过"：
    // 宁可少显示一个"你停用过"，也不要给从没见过的模型挂上它。
    (
        "ALTER TABLE account_models ADD COLUMN excluded INTEGER NOT NULL DEFAULT 0",
        "补目录行停用标记",
    ),
    // 目标从此只由目录调和生成（§16.3）：手工建的目标如果没有对应目录行，下一次
    // 调和就会被撤下。先把它们补进目录，升级不能悄悄丢调度目标。
    (
        "INSERT OR IGNORE INTO account_models
            (account_id, upstream_model, public_name, selected, excluded, missing, discovered_at)
         SELECT t.account_id, t.upstream_model, m.name, 1, 0, 0, t.created_at
           FROM dispatch_targets t
           JOIN logical_models m ON m.id = t.logical_model_id
          ORDER BY t.created_at",
        "把手工目标补进目录",
    ),
    // 同一账号 + 上游模型挂在多个逻辑模型上只可能来自旧的手工接口；目录每行只
    // 对应一个目标。保留目录行指向的那个，其余删除。
    (
        "DELETE FROM dispatch_targets
          WHERE EXISTS (
                SELECT 1 FROM logical_models m, account_models am
                 WHERE m.id = dispatch_targets.logical_model_id
                   AND am.account_id = dispatch_targets.account_id
                   AND am.upstream_model = dispatch_targets.upstream_model
                   AND am.public_name <> m.name
          )
            AND EXISTS (
                SELECT 1 FROM dispatch_targets t2
                  JOIN logical_models m2 ON m2.id = t2.logical_model_id
                  JOIN account_models am2 ON am2.account_id = t2.account_id
                                         AND am2.upstream_model = t2.upstream_model
                 WHERE t2.account_id = dispatch_targets.account_id
                   AND t2.upstream_model = dispatch_targets.upstream_model
                   AND am2.public_name = m2.name
          )",
        "清理重复目标",
    ),
    // 手工逻辑模型的入口已经删除：没有目标的逻辑模型从此不可达，一并清掉。
    (
        "DELETE FROM logical_models
          WHERE id NOT IN (SELECT logical_model_id FROM dispatch_targets)",
        "清理零目标逻辑模型",
    ),
    (
        "ALTER TABLE logical_models DROP COLUMN origin",
        "删除逻辑模型来源",
    ),
    ("DROP TABLE IF EXISTS account_aliases", "删除旧别名表"),
    ("DROP TABLE IF EXISTS performance_buckets", "删除性能聚合表"),
];

/// v25 → v26，整段在一个事务里完成，失败时库保持 v25 原样。
///
/// 删列直接用 `ALTER TABLE ... DROP COLUMN`；只有 `upstream_accounts` 要改外键
/// 动作（CASCADE → SET NULL），SQLite 改不了约束，只能重建表：建新表 → 拷数据
/// → 删旧表 → 新表改回原名。两件事必须小心：
///
/// 1. 外键打开时 `DROP TABLE` 会先做一次隐式 DELETE，级联删光 Key 池、目录与
///    目标——所以外键要先关掉，而 `PRAGMA foreign_keys` 在事务内静默无效，
///    只能在事务外、对**同一条连接**设置；
/// 2. 关掉外键之后任何一步失败都不能用 `?` 直接返回，否则连接会带着"外键已关"
///    的状态回到池里。整段收进内层 async 块，先恢复外键再决定成败。
///
/// `legacy_alter_table` 默认关闭，所以"新表改回原名"时子表里的引用按名字仍然
/// 指向它，不会被改写成临时表名。
async fn migrate_v25_to_v26(pool: &SqlitePool) -> Result<()> {
    let mut conn = pool.acquire().await.context("v26 迁移取连接失败")?;
    sqlx::query("PRAGMA foreign_keys = OFF")
        .execute(&mut *conn)
        .await
        .context("v26 迁移前关闭外键失败")?;
    let outcome: Result<()> = async {
        let mut tx = conn.begin().await.context("开始 v26 迁移事务失败")?;
        for (statement, what) in V26_STATEMENTS {
            sqlx::query(sqlx::AssertSqlSafe(*statement))
                .execute(&mut *tx)
                .await
                .with_context(|| format!("v26 迁移{what}失败"))?;
        }
        let dangling = sqlx::query("PRAGMA foreign_key_check")
            .fetch_all(&mut *tx)
            .await
            .context("v26 迁移检查外键失败")?;
        if !dangling.is_empty() {
            anyhow::bail!(
                "v26 迁移后有 {} 处引用不完整，已回滚；请把数据库交给维护者排查",
                dangling.len()
            );
        }
        write_schema_version_of(&mut tx, 26).await?;
        tx.commit().await.context("提交 v26 迁移失败")?;
        Ok(())
    }
    .await;
    let restored = sqlx::query("PRAGMA foreign_keys = ON")
        .execute(&mut *conn)
        .await
        .context("v26 迁移恢复外键失败");
    drop(conn);
    outcome?;
    restored?;
    tracing::info!("数据库结构已从 v25 升级到 v26");
    Ok(())
}

/// v26 → v27：`target_perf_snapshot` 新增 `perf_weight` 与 `last_success_at`。
///
/// 幂等检查列是否已存在：避免重入或半迁移状态报错。
async fn migrate_v26_to_v27(pool: &SqlitePool) -> Result<()> {
    let mut tx = pool.begin().await.context("开始 v27 迁移事务失败")?;
    let existing: Vec<String> =
        sqlx::query_scalar("SELECT name FROM pragma_table_info('target_perf_snapshot')")
            .fetch_all(&mut *tx)
            .await
            .context("v27 迁移检查 target_perf_snapshot 列失败")?;
    if !existing.iter().any(|name| name == "perf_weight") {
        sqlx::query(
            "ALTER TABLE target_perf_snapshot ADD COLUMN perf_weight REAL NOT NULL DEFAULT 0",
        )
        .execute(&mut *tx)
        .await
        .context("v27 迁移新增 target_perf_snapshot.perf_weight 失败")?;
    }
    if !existing.iter().any(|name| name == "last_success_at") {
        sqlx::query(
            "ALTER TABLE target_perf_snapshot ADD COLUMN last_success_at INTEGER NOT NULL DEFAULT 0",
        )
        .execute(&mut *tx)
        .await
        .context("v27 迁移新增 target_perf_snapshot.last_success_at 失败")?;
    }
    if !existing.iter().any(|name| name == "first_token_dev_ms") {
        sqlx::query(
            "ALTER TABLE target_perf_snapshot ADD COLUMN first_token_dev_ms REAL NOT NULL DEFAULT 0",
        )
        .execute(&mut *tx)
        .await
        .context("v27 迁移新增 target_perf_snapshot.first_token_dev_ms 失败")?;
    }
    if !existing.iter().any(|name| name == "total_dev_ms") {
        sqlx::query(
            "ALTER TABLE target_perf_snapshot ADD COLUMN total_dev_ms REAL NOT NULL DEFAULT 0",
        )
        .execute(&mut *tx)
        .await
        .context("v27 迁移新增 target_perf_snapshot.total_dev_ms 失败")?;
    }
    write_schema_version_of(&mut tx, 27).await?;
    tx.commit().await.context("提交 v27 迁移失败")?;
    tracing::info!("数据库结构已从 v26 升级到 v27");
    Ok(())
}

/// v27 → v28：补齐 target_perf_snapshot.rated_weight/last_rated_at 列，移除冗余/无效索引并建立覆盖索引。
async fn migrate_v27_to_v28(pool: &SqlitePool) -> Result<()> {
    let mut tx = pool
        .begin_with("BEGIN IMMEDIATE")
        .await
        .context("开始 v28 迁移事务失败")?;
    let existing: Vec<String> =
        sqlx::query_scalar("SELECT name FROM pragma_table_info('target_perf_snapshot')")
            .fetch_all(&mut *tx)
            .await
            .context("读取 target_perf_snapshot 列清单失败")?;
    if !existing.iter().any(|name| name == "rated_weight") {
        sqlx::query("ALTER TABLE target_perf_snapshot ADD COLUMN rated_weight REAL")
            .execute(&mut *tx)
            .await
            .context("v28 迁移新增 target_perf_snapshot.rated_weight 失败")?;
    }
    if !existing.iter().any(|name| name == "last_rated_at") {
        sqlx::query(
            "ALTER TABLE target_perf_snapshot ADD COLUMN last_rated_at INTEGER NOT NULL DEFAULT 0",
        )
        .execute(&mut *tx)
        .await
        .context("v28 迁移新增 target_perf_snapshot.last_rated_at 失败")?;
    }
    for (stmt, what) in [
        (
            "DROP INDEX IF EXISTS idx_attempts_request",
            "删除冗余尝试索引",
        ),
        (
            "DROP INDEX IF EXISTS idx_records_target_dimension",
            "删除失效四列目标索引",
        ),
        (
            "CREATE INDEX IF NOT EXISTS idx_records_started_summary
                ON request_records(started_at DESC, http_status, error_code, duration_ms)",
            "创建概览覆盖索引",
        ),
        (
            "CREATE INDEX IF NOT EXISTS idx_records_target_started
                ON request_records(target_id, started_at DESC)",
            "创建目标时间倒序索引",
        ),
        (
            "CREATE INDEX IF NOT EXISTS idx_records_account_model_started
                ON request_records(account_id, logical_model, started_at DESC)",
            "创建账号模型时间索引",
        ),
    ] {
        sqlx::query(sqlx::AssertSqlSafe(stmt))
            .execute(&mut *tx)
            .await
            .with_context(|| format!("v28 迁移{what}失败"))?;
    }
    write_schema_version_of(&mut tx, 28).await?;
    tx.commit().await.context("提交 v28 迁移失败")?;
    tracing::info!("数据库结构已从 v27 升级到 v28");
    Ok(())
}

/// v28 → v29：`upstream_accounts` 新增分组备用账号标记 `is_backup`。
///
/// 幂等检查列是否已存在，老库已有账号默认均为正常账号（`is_backup = 0`）。
async fn migrate_v28_to_v29(pool: &SqlitePool) -> Result<()> {
    let mut tx = pool
        .begin_with("BEGIN IMMEDIATE")
        .await
        .context("开始 v29 迁移事务失败")?;
    let existing: Vec<String> =
        sqlx::query_scalar("SELECT name FROM pragma_table_info('upstream_accounts')")
            .fetch_all(&mut *tx)
            .await
            .context("读取 upstream_accounts 列清单失败")?;
    if !existing.iter().any(|name| name == "is_backup") {
        sqlx::query(
            "ALTER TABLE upstream_accounts ADD COLUMN is_backup INTEGER NOT NULL DEFAULT 0",
        )
        .execute(&mut *tx)
        .await
        .context("v29 迁移新增 upstream_accounts.is_backup 失败")?;
    }
    write_schema_version_of(&mut tx, 29).await?;
    tx.commit().await.context("提交 v29 迁移失败")?;
    tracing::info!("数据库结构已从 v28 升级到 v29");
    Ok(())
}

/// v29 → v30：新增统一异步资源亲和定位表 `upstream_resources` 及 `image_tasks` 组合索引。
async fn migrate_v29_to_v30(pool: &SqlitePool) -> Result<()> {
    let mut tx = pool
        .begin_with("BEGIN IMMEDIATE")
        .await
        .context("开始 v30 迁移事务失败")?;
    for (stmt, what) in [
        (
            "CREATE TABLE IF NOT EXISTS upstream_resources (
                group_id       TEXT NOT NULL,
                kind           TEXT NOT NULL,
                resource_id    TEXT NOT NULL,
                account_id     TEXT NOT NULL,
                target_id      TEXT NOT NULL,
                key_digest     TEXT NOT NULL,
                logical_model  TEXT NOT NULL DEFAULT '',
                upstream_model TEXT NOT NULL DEFAULT '',
                protocol       TEXT NOT NULL DEFAULT 'openai_chat',
                endpoint       TEXT NOT NULL DEFAULT '',
                meta_json      TEXT,
                created_at     INTEGER NOT NULL,
                expires_at     INTEGER NOT NULL,
                PRIMARY KEY (group_id, kind, resource_id)
            )",
            "创建 upstream_resources 表",
        ),
        (
            "CREATE INDEX IF NOT EXISTS idx_upstream_resources_expires
                ON upstream_resources(expires_at)",
            "创建 upstream_resources 过期索引",
        ),
        (
            "CREATE INDEX IF NOT EXISTS idx_upstream_resources_group_kind_created
                ON upstream_resources(group_id, kind, created_at DESC)",
            "创建 upstream_resources 分组类别倒序索引",
        ),
        (
            "CREATE INDEX IF NOT EXISTS idx_image_tasks_group_task
                ON image_tasks(group_id, task_id, created_at DESC)",
            "创建 image_tasks 分组任务索引",
        ),
    ] {
        sqlx::query(sqlx::AssertSqlSafe(stmt))
            .execute(&mut *tx)
            .await
            .with_context(|| format!("v30 迁移{what}失败"))?;
    }
    write_schema_version_of(&mut tx, 30).await?;
    tx.commit().await.context("提交 v30 迁移失败")?;
    tracing::info!("数据库结构已从 v29 升级到 v30");
    Ok(())
}

/// v30 → v31：为 `account_models` 与 `request_records` 补齐按次计费价格与反事实对比列。
async fn migrate_v30_to_v31(pool: &SqlitePool) -> Result<()> {
    let mut tx = pool
        .begin_with("BEGIN IMMEDIATE")
        .await
        .context("开始 v31 迁移事务失败")?;
    let model_cols: Vec<String> =
        sqlx::query_scalar("SELECT name FROM pragma_table_info('account_models')")
            .fetch_all(&mut *tx)
            .await
            .context("读取 account_models 列清单失败")?;
    for col in ["upstream_call_price", "manual_call_price"] {
        if !model_cols.iter().any(|name| name == col) {
            let stmt = format!("ALTER TABLE account_models ADD COLUMN {col} INTEGER");
            sqlx::query(sqlx::AssertSqlSafe(stmt))
                .execute(&mut *tx)
                .await
                .with_context(|| format!("v31 迁移新增 account_models.{col} 失败"))?;
        }
    }
    let record_cols: Vec<String> =
        sqlx::query_scalar("SELECT name FROM pragma_table_info('request_records')")
            .fetch_all(&mut *tx)
            .await
            .context("读取 request_records 列清单失败")?;
    for col in [
        "effective_call_price",
        "cheapest_call_price",
        "dearest_call_price",
    ] {
        if !record_cols.iter().any(|name| name == col) {
            let stmt = format!("ALTER TABLE request_records ADD COLUMN {col} INTEGER");
            sqlx::query(sqlx::AssertSqlSafe(stmt))
                .execute(&mut *tx)
                .await
                .with_context(|| format!("v31 迁移新增 request_records.{col} 失败"))?;
        }
    }
    write_schema_version_of(&mut tx, 31).await?;
    tx.commit().await.context("提交 v31 迁移失败")?;
    tracing::info!("数据库结构已从 v30 升级到 v31");
    Ok(())
}

/// v31 → v32：为 `upstream_accounts` 与 `account_models` 新增媒体端点能力声明列 `media_capabilities`。
async fn migrate_v31_to_v32(pool: &SqlitePool) -> Result<()> {
    let mut tx = pool
        .begin_with("BEGIN IMMEDIATE")
        .await
        .context("开始 v32 迁移事务失败")?;
    for table in ["upstream_accounts", "account_models"] {
        let query = format!("SELECT name FROM pragma_table_info('{table}')");
        let existing: Vec<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(query))
            .fetch_all(&mut *tx)
            .await
            .with_context(|| format!("读取 {table} 列清单失败"))?;
        if !existing.iter().any(|name| name == "media_capabilities") {
            let stmt = format!("ALTER TABLE {table} ADD COLUMN media_capabilities TEXT");
            sqlx::query(sqlx::AssertSqlSafe(stmt))
                .execute(&mut *tx)
                .await
                .with_context(|| format!("v32 迁移新增 {table}.media_capabilities 失败"))?;
        }
    }
    write_schema_version_of(&mut tx, 32).await?;
    tx.commit().await.context("提交 v32 迁移失败")?;
    tracing::info!("数据库结构已从 v31 升级到 v32");
    Ok(())
}

/// v32 → v33：为 `groups` 新增下游 Sub2API 分组绑定与价格门控列，为 `account_models` 新增上游基准价格快照列。
async fn migrate_v32_to_v33(pool: &SqlitePool) -> Result<()> {
    let mut tx = pool
        .begin_with("BEGIN IMMEDIATE")
        .await
        .context("开始 v33 迁移事务失败")?;

    let group_cols: Vec<String> =
        sqlx::query_scalar("SELECT name FROM pragma_table_info('groups')")
            .fetch_all(&mut *tx)
            .await
            .context("读取 groups 列清单失败")?;
    for (col, ddl) in [
        ("downstream_group_id", "INTEGER"),
        ("downstream_group_name", "TEXT"),
        ("enforce_downstream_price", "INTEGER NOT NULL DEFAULT 1"),
    ] {
        if !group_cols.iter().any(|name| name == col) {
            let stmt = format!("ALTER TABLE groups ADD COLUMN {col} {ddl}");
            sqlx::query(sqlx::AssertSqlSafe(stmt))
                .execute(&mut *tx)
                .await
                .with_context(|| format!("v33 迁移新增 groups.{col} 失败"))?;
        }
    }

    let model_cols: Vec<String> =
        sqlx::query_scalar("SELECT name FROM pragma_table_info('account_models')")
            .fetch_all(&mut *tx)
            .await
            .context("读取 account_models 列清单失败")?;
    for (col, ddl) in [
        ("upstream_billing_mode", "TEXT"),
        ("upstream_price_currency", "TEXT"),
        ("upstream_input_price", "INTEGER"),
        ("upstream_output_price", "INTEGER"),
        ("upstream_cache_read_price", "INTEGER"),
        ("upstream_cache_write_price", "INTEGER"),
    ] {
        if !model_cols.iter().any(|name| name == col) {
            let stmt = format!("ALTER TABLE account_models ADD COLUMN {col} {ddl}");
            sqlx::query(sqlx::AssertSqlSafe(stmt))
                .execute(&mut *tx)
                .await
                .with_context(|| format!("v33 迁移新增 account_models.{col} 失败"))?;
        }
    }

    write_schema_version_of(&mut tx, 33).await?;
    tx.commit().await.context("提交 v33 迁移失败")?;
    tracing::info!("数据库结构已从 v32 升级到 v33");
    Ok(())
}

/// v33 → v34：新增 `sub2api_sites` 表保存 Sub2API 站点级登录会话凭据。
async fn migrate_v33_to_v34(pool: &SqlitePool) -> Result<()> {
    let mut tx = pool.begin().await.context("启动 v34 迁移事务失败")?;

    sqlx::query(
        "CREATE TABLE IF NOT EXISTS sub2api_sites (
            base_url             TEXT PRIMARY KEY,
            sealed_refresh_token BLOB NOT NULL,
            sealed_access_token  BLOB,
            access_expires_at    INTEGER,
            generation           INTEGER NOT NULL DEFAULT 1,
            last_refreshed_at    INTEGER,
            last_error           TEXT,
            updated_at           INTEGER NOT NULL
        )",
    )
    .execute(&mut *tx)
    .await
    .context("v34 迁移创建 sub2api_sites 表失败")?;

    write_schema_version_of(&mut tx, 34).await?;
    tx.commit().await.context("提交 v34 迁移失败")?;
    tracing::info!("数据库结构已从 v33 升级到 v34");
    Ok(())
}

/// v34 → v35：新增分组/模型级按次单价上限、按次最低价严格优先开关，以及多档位按次价与视频按秒价列。
async fn migrate_v34_to_v35(pool: &SqlitePool) -> Result<()> {
    let mut tx = pool
        .begin_with("BEGIN IMMEDIATE")
        .await
        .context("开始 v35 迁移事务失败")?;

    let group_cols: Vec<String> =
        sqlx::query_scalar("SELECT name FROM pragma_table_info('groups')")
            .fetch_all(&mut *tx)
            .await
            .context("读取 groups 列清单失败")?;
    for (col, ddl) in [
        ("call_price_limit", "INTEGER"),
        ("per_call_lowest_price_first", "INTEGER NOT NULL DEFAULT 0"),
    ] {
        if !group_cols.iter().any(|name| name == col) {
            let stmt = format!("ALTER TABLE groups ADD COLUMN {col} {ddl}");
            sqlx::query(sqlx::AssertSqlSafe(stmt))
                .execute(&mut *tx)
                .await
                .with_context(|| format!("v35 迁移新增 groups.{col} 失败"))?;
        }
    }

    let logical_cols: Vec<String> =
        sqlx::query_scalar("SELECT name FROM pragma_table_info('logical_models')")
            .fetch_all(&mut *tx)
            .await
            .context("读取 logical_models 列清单失败")?;
    if !logical_cols.iter().any(|name| name == "call_price_limit") {
        sqlx::query("ALTER TABLE logical_models ADD COLUMN call_price_limit INTEGER")
            .execute(&mut *tx)
            .await
            .context("v35 迁移新增 logical_models.call_price_limit 失败")?;
    }

    let model_cols: Vec<String> =
        sqlx::query_scalar("SELECT name FROM pragma_table_info('account_models')")
            .fetch_all(&mut *tx)
            .await
            .context("读取 account_models 列清单失败")?;
    for (col, ddl) in [
        ("upstream_call_price_tiers", "TEXT"),
        ("upstream_video_price", "INTEGER"),
        ("upstream_video_price_tiers", "TEXT"),
    ] {
        if !model_cols.iter().any(|name| name == col) {
            let stmt = format!("ALTER TABLE account_models ADD COLUMN {col} {ddl}");
            sqlx::query(sqlx::AssertSqlSafe(stmt))
                .execute(&mut *tx)
                .await
                .with_context(|| format!("v35 迁移新增 account_models.{col} 失败"))?;
        }
    }

    write_schema_version_of(&mut tx, 35).await?;
    tx.commit().await.context("提交 v35 迁移失败")?;
    tracing::info!("数据库结构已从 v34 升级到 v35");
    Ok(())
}

/// v35 → v36：`account_models` 新增手动 Token 基准单价覆盖列（输入/输出/缓存读/缓存写，USD/MTok 定点 10^6）。
async fn migrate_v35_to_v36(pool: &SqlitePool) -> Result<()> {
    let mut tx = pool
        .begin_with("BEGIN IMMEDIATE")
        .await
        .context("开始 v36 迁移事务失败")?;

    let model_cols: Vec<String> =
        sqlx::query_scalar("SELECT name FROM pragma_table_info('account_models')")
            .fetch_all(&mut *tx)
            .await
            .context("读取 account_models 列清单失败")?;
    for (col, ddl) in [
        ("manual_input_price", "INTEGER"),
        ("manual_output_price", "INTEGER"),
        ("manual_cache_read_price", "INTEGER"),
        ("manual_cache_write_price", "INTEGER"),
    ] {
        if !model_cols.iter().any(|name| name == col) {
            let stmt = format!("ALTER TABLE account_models ADD COLUMN {col} {ddl}");
            sqlx::query(sqlx::AssertSqlSafe(stmt))
                .execute(&mut *tx)
                .await
                .with_context(|| format!("v36 迁移新增 account_models.{col} 失败"))?;
        }
    }

    write_schema_version_of(&mut tx, 36).await?;
    tx.commit().await.context("提交 v36 迁移失败")?;
    tracing::info!("数据库结构已从 v35 升级到 v36");
    Ok(())
}

/// v36 → v37：`sub2api_sites` 新增 `alias_urls` 列（JSON 字符串数组），用于关联不同主域的推理端点。
async fn migrate_v36_to_v37(pool: &SqlitePool) -> Result<()> {
    let mut tx = pool
        .begin_with("BEGIN IMMEDIATE")
        .await
        .context("开始 v37 迁移事务失败")?;

    let cols: Vec<String> =
        sqlx::query_scalar("SELECT name FROM pragma_table_info('sub2api_sites')")
            .fetch_all(&mut *tx)
            .await
            .context("读取 sub2api_sites 列清单失败")?;
    if !cols.iter().any(|name| name == "alias_urls") {
        sqlx::query("ALTER TABLE sub2api_sites ADD COLUMN alias_urls TEXT")
            .execute(&mut *tx)
            .await
            .context("v37 迁移新增 sub2api_sites.alias_urls 失败")?;
    }

    write_schema_version_of(&mut tx, 37).await?;
    tx.commit().await.context("提交 v37 迁移失败")?;
    tracing::info!("数据库结构已从 v36 升级到 v37");
    Ok(())
}

/// 打开一个仅存在于内存中的数据库，供测试使用。
pub async fn open_in_memory() -> Result<SqlitePool> {
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect_lazy_with(SqliteConnectOptions::from_str("sqlite::memory:")?.foreign_keys(true));
    prepare_schema(&pool).await?;
    Ok(pool)
}

async fn apply_schema(pool: &SqlitePool) -> Result<()> {
    sqlx::raw_sql(SCHEMA)
        .execute(pool)
        .await
        .context("初始化数据库结构失败")?;
    Ok(())
}

/// 当前 Unix 秒。
pub fn now_unix() -> i64 {
    time::OffsetDateTime::now_utc().unix_timestamp()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn migrate_v32_to_v33_adds_columns_and_preserves_existing_rows() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_lazy_with(SqliteConnectOptions::from_str("sqlite::memory:").unwrap());

        sqlx::raw_sql(
            r#"
            CREATE TABLE app_settings (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL,
                updated_at INTEGER NOT NULL DEFAULT 0
            );
            INSERT INTO app_settings (key, value, updated_at) VALUES ('schema_version', '32', 0);
            CREATE TABLE groups (
                id TEXT PRIMARY KEY,
                name TEXT NOT NULL
            );
            INSERT INTO groups (id, name) VALUES ('grp_legacy', 'legacy');
            CREATE TABLE account_models (
                account_id TEXT NOT NULL,
                upstream_model TEXT NOT NULL,
                PRIMARY KEY (account_id, upstream_model)
            );
            INSERT INTO account_models (account_id, upstream_model) VALUES ('acc_1', 'gpt-test');
            "#,
        )
        .execute(&pool)
        .await
        .unwrap();

        migrate_v32_to_v33(&pool).await.unwrap();
        // 幂等重跑一次不应报错。
        migrate_v32_to_v33(&pool).await.unwrap();

        let version: String =
            sqlx::query_scalar("SELECT value FROM app_settings WHERE key = 'schema_version'")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(version, "33");

        let (down_id, down_name, enforce): (Option<i64>, Option<String>, i64) = sqlx::query_as(
            "SELECT downstream_group_id, downstream_group_name, enforce_downstream_price FROM groups WHERE id = 'grp_legacy'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(down_id, None);
        assert_eq!(down_name, None);
        assert_eq!(enforce, 1);

        let cols: Vec<String> =
            sqlx::query_scalar("SELECT name FROM pragma_table_info('account_models')")
                .fetch_all(&pool)
                .await
                .unwrap();
        for expected in [
            "upstream_billing_mode",
            "upstream_price_currency",
            "upstream_input_price",
            "upstream_output_price",
            "upstream_cache_read_price",
            "upstream_cache_write_price",
        ] {
            assert!(
                cols.iter().any(|c| c == expected),
                "account_models 缺少列 {expected}"
            );
        }
    }

    #[tokio::test]
    async fn migrate_v33_to_v34_creates_sub2api_sites_table_idempotently() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_lazy_with(SqliteConnectOptions::from_str("sqlite::memory:").unwrap());

        sqlx::raw_sql(
            r#"
            CREATE TABLE app_settings (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL,
                updated_at INTEGER NOT NULL DEFAULT 0
            );
            INSERT INTO app_settings (key, value, updated_at) VALUES ('schema_version', '33', 0);
            "#,
        )
        .execute(&pool)
        .await
        .unwrap();

        migrate_v33_to_v34(&pool).await.unwrap();
        // 幂等重跑一次不应报错。
        migrate_v33_to_v34(&pool).await.unwrap();

        let version: String =
            sqlx::query_scalar("SELECT value FROM app_settings WHERE key = 'schema_version'")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(version, "34");

        let cols: Vec<String> =
            sqlx::query_scalar("SELECT name FROM pragma_table_info('sub2api_sites')")
                .fetch_all(&pool)
                .await
                .unwrap();
        for expected in [
            "base_url",
            "sealed_refresh_token",
            "sealed_access_token",
            "access_expires_at",
            "generation",
            "last_refreshed_at",
            "last_error",
            "updated_at",
        ] {
            assert!(
                cols.iter().any(|c| c == expected),
                "sub2api_sites 缺少列 {expected}"
            );
        }
    }

    #[tokio::test]
    async fn migrate_v34_to_v35_adds_columns_and_is_idempotent() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_lazy_with(SqliteConnectOptions::from_str("sqlite::memory:").unwrap());

        sqlx::raw_sql(
            r#"
            CREATE TABLE app_settings (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL,
                updated_at INTEGER NOT NULL DEFAULT 0
            );
            INSERT INTO app_settings (key, value, updated_at) VALUES ('schema_version', '34', 0);
            CREATE TABLE groups (
                id TEXT PRIMARY KEY,
                name TEXT NOT NULL
            );
            INSERT INTO groups (id, name) VALUES ('grp_1', 'legacy');
            CREATE TABLE logical_models (
                id TEXT PRIMARY KEY,
                name TEXT NOT NULL
            );
            INSERT INTO logical_models (id, name) VALUES ('lm_1', 'gpt-image-1');
            CREATE TABLE account_models (
                account_id TEXT NOT NULL,
                upstream_model TEXT NOT NULL,
                PRIMARY KEY (account_id, upstream_model)
            );
            INSERT INTO account_models (account_id, upstream_model) VALUES ('acc_1', 'gpt-image-1');
            "#,
        )
        .execute(&pool)
        .await
        .unwrap();

        migrate_v34_to_v35(&pool).await.unwrap();
        // 幂等重跑一次不应报错。
        migrate_v34_to_v35(&pool).await.unwrap();

        let version: String =
            sqlx::query_scalar("SELECT value FROM app_settings WHERE key = 'schema_version'")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(version, "35");

        let (call_limit, lowest_first): (Option<i64>, i64) = sqlx::query_as(
            "SELECT call_price_limit, per_call_lowest_price_first FROM groups WHERE id = 'grp_1'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(call_limit, None);
        assert_eq!(lowest_first, 0);

        let lm_limit: Option<i64> =
            sqlx::query_scalar("SELECT call_price_limit FROM logical_models WHERE id = 'lm_1'")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(lm_limit, None);

        let cols: Vec<String> =
            sqlx::query_scalar("SELECT name FROM pragma_table_info('account_models')")
                .fetch_all(&pool)
                .await
                .unwrap();
        for expected in [
            "upstream_call_price_tiers",
            "upstream_video_price",
            "upstream_video_price_tiers",
        ] {
            assert!(
                cols.iter().any(|c| c == expected),
                "account_models 缺少列 {expected}"
            );
        }
    }

    #[tokio::test]
    async fn migrate_v35_to_v36_adds_manual_token_price_columns_and_is_idempotent() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_lazy_with(SqliteConnectOptions::from_str("sqlite::memory:").unwrap());

        sqlx::raw_sql(
            r#"
            CREATE TABLE app_settings (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL,
                updated_at INTEGER NOT NULL DEFAULT 0
            );
            INSERT INTO app_settings (key, value, updated_at) VALUES ('schema_version', '35', 0);
            CREATE TABLE account_models (
                account_id TEXT NOT NULL,
                upstream_model TEXT NOT NULL,
                PRIMARY KEY (account_id, upstream_model)
            );
            INSERT INTO account_models (account_id, upstream_model) VALUES ('acc_1', 'deepseek-v4.1-flash');
            "#,
        )
        .execute(&pool)
        .await
        .unwrap();

        migrate_v35_to_v36(&pool).await.unwrap();
        migrate_v35_to_v36(&pool).await.unwrap();

        let version: String =
            sqlx::query_scalar("SELECT value FROM app_settings WHERE key = 'schema_version'")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(version, "36");

        let cols: Vec<String> =
            sqlx::query_scalar("SELECT name FROM pragma_table_info('account_models')")
                .fetch_all(&pool)
                .await
                .unwrap();
        for expected in [
            "manual_input_price",
            "manual_output_price",
            "manual_cache_read_price",
            "manual_cache_write_price",
        ] {
            assert!(
                cols.iter().any(|c| c == expected),
                "account_models 缺少列 {expected}"
            );
        }
    }

    #[tokio::test]
    async fn migrate_v36_to_v37_adds_sub2api_alias_urls_idempotently() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_lazy_with(SqliteConnectOptions::from_str("sqlite::memory:").unwrap());

        sqlx::raw_sql(
            r#"
            CREATE TABLE app_settings (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL,
                updated_at INTEGER NOT NULL DEFAULT 0
            );
            INSERT INTO app_settings (key, value, updated_at) VALUES ('schema_version', '36', 0);
            CREATE TABLE sub2api_sites (
                base_url TEXT PRIMARY KEY,
                sealed_refresh_token BLOB NOT NULL,
                sealed_access_token BLOB,
                access_expires_at INTEGER,
                generation INTEGER NOT NULL DEFAULT 1,
                last_refreshed_at INTEGER,
                last_error TEXT,
                updated_at INTEGER NOT NULL
            );
            INSERT INTO sub2api_sites (base_url, sealed_refresh_token, updated_at)
            VALUES ('https://panel.example.com', X'0102', 100);
            "#,
        )
        .execute(&pool)
        .await
        .unwrap();

        migrate_v36_to_v37(&pool).await.unwrap();
        // 幂等重跑一次不应报错。
        migrate_v36_to_v37(&pool).await.unwrap();

        let version: String =
            sqlx::query_scalar("SELECT value FROM app_settings WHERE key = 'schema_version'")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(version, "37");

        let cols: Vec<String> =
            sqlx::query_scalar("SELECT name FROM pragma_table_info('sub2api_sites')")
                .fetch_all(&pool)
                .await
                .unwrap();
        assert!(
            cols.iter().any(|c| c == "alias_urls"),
            "sub2api_sites 缺少列 alias_urls"
        );
        let preserved: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM sub2api_sites WHERE base_url = 'https://panel.example.com'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(preserved, 1);
    }
}

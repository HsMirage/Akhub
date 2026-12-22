//! 仓储层：领域对象的读写。所有 SQL 集中在这里，其余模块只见领域类型。

use anyhow::{Context, Result, bail};
use serde_json::Value;
use sqlx::{Row, SqlitePool};

use super::now_unix;

pub use super::config::{AccountKeyRow, AccountKeyWrite, AccountModelRow};
use crate::domain::{Multiplier, MultiplierMode, Protocol};

/// 单条 Responses 状态可重放正文（密封后）的上限（§15.2）。
pub const MAX_RESPONSE_STATE_BODY: usize = 8 * 1024 * 1024;

/// "一次请求成功"的统一 SQL 口径（§6.2、§6.8、§22）。
///
/// 成功 = 2xx **且**没有留下任何网关错误码。两个条件缺一不可：客户端中途断开
/// 时响应头早就是 200 了（`client_gone`），流内错误同理——只看状态码会把它们
/// 算进成功率，概览与成本页就会拿出比实际乐观的成绩单。
///
/// 用一次 [`format!`] 拼进各条聚合查询：`sqlx::query` 只接受字面量 SQL，而
/// 拼接进去的只有这个常量，不含任何外部输入。
const SUCCESS: &str = "http_status >= 200 AND http_status < 300 AND error_code IS NULL";
/// 恢复账号 Key 池，返回每个账号第一把 Key 的密文（供写回镜像用）。
///
/// 两条路径：
/// 1. 备份带 `account_keys`（v10 及以后）——逐条重新密封。
/// 2. 备份只有 `secrets`（v10 之前）——把单把 Key 展开成"一把 Key 的池"，
///    这样恢复进新库之后走的是同一套代码路径。
///
/// 与迁移同理，恢复时的凭据必须用**本机主密钥**重新 seal：备份文件跨机器
/// 可用，密文不跨机器（§23.5）。
async fn restore_account_keys(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    rows: &[Value],
    secrets: &[Value],
    cipher: &crate::security::Cipher,
) -> Result<Vec<(String, Vec<u8>)>> {
    let mut first: Vec<(String, Vec<u8>)> = Vec::new();

    if rows.is_empty() {
        for (index, secret) in secrets.iter().enumerate() {
            let account_id = str_field(secret, "account_id");
            if account_id.is_empty() {
                continue;
            }
            let api_key = str_field(secret, "api_key");
            if api_key.is_empty() {
                continue;
            }
            let sealed = cipher.seal(api_key.as_bytes())?;
            sqlx::query(
                "INSERT INTO upstream_account_keys
                    (id, account_id, label, sealed_key, credential_digest,
                     limit_rpm, limit_tpm, limit_concurrency, enabled, created_at)
                 VALUES (?, ?, '', ?, ?, NULL, NULL, NULL, 1, ?)",
            )
            .bind(new_id("key"))
            .bind(&account_id)
            .bind(&sealed)
            .bind(crate::security::credential_digest(&api_key))
            .bind(now_unix() + index as i64)
            .execute(&mut **tx)
            .await?;
            // 镜像只留该账号的第一把 Key；同一个账号出现第二条时忽略。
            if !first.iter().any(|(id, _)| *id == account_id) {
                first.push((account_id, sealed));
            }
        }
        return Ok(first);
    }

    // 备份自己的创建顺序就是界面顺序，逐条按 created_at 恢复即可。
    let mut ordered: Vec<&Value> = rows.iter().collect();
    ordered.sort_by_key(|row| int_field(row, "created_at"));
    let mut seen: std::collections::HashSet<String> = std::collections::HashSet::new();
    for (index, row) in ordered.iter().enumerate() {
        let account_id = str_field(row, "account_id");
        if account_id.is_empty() {
            continue;
        }
        let api_key = str_field(row, "api_key");
        let sealed = cipher.seal(api_key.as_bytes())?;
        // 备份里的 ID 可能与其他账号或历史行撞车；缺失或重复时另发一个新 ID。
        let stored_id = str_field(row, "id");
        let id = if stored_id.is_empty() || !seen.insert(stored_id.clone()) {
            new_id("key")
        } else {
            stored_id
        };
        sqlx::query(
            "INSERT INTO upstream_account_keys
                (id, account_id, label, sealed_key, credential_digest,
                 limit_rpm, limit_tpm, limit_concurrency, enabled, created_at)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(&id)
        .bind(&account_id)
        .bind(str_field(row, "label"))
        .bind(&sealed)
        .bind(crate::security::credential_digest(&api_key))
        .bind(int_opt_field(row, "limit_rpm"))
        .bind(int_opt_field(row, "limit_tpm"))
        .bind(int_opt_field(row, "limit_concurrency"))
        .bind(bool_field(row, "enabled"))
        .bind(now_unix() + index as i64)
        .execute(&mut **tx)
        .await?;
        if !first.iter().any(|(id, _)| *id == account_id) {
            first.push((account_id, sealed));
        }
    }
    Ok(first)
}

#[derive(Clone)]
pub struct Store {
    /// 写池（同时作为默认/单池兜底）。
    pool: SqlitePool,
    /// 专用只读池：隔离大窗口聚合/分页读，避免挤占落盘与配置写连接。
    reader: SqlitePool,
}

fn new_id(prefix: &str) -> String {
    format!("{prefix}_{}", ulid::Ulid::generate())
}

impl Store {
    pub fn new(pool: SqlitePool) -> Self {
        Self {
            reader: pool.clone(),
            pool,
        }
    }

    pub fn with_pools(writer: SqlitePool, reader: SqlitePool) -> Self {
        Self {
            pool: writer,
            reader,
        }
    }

    pub fn pool(&self) -> &SqlitePool {
        &self.pool
    }

    pub fn reader_pool(&self) -> &SqlitePool {
        &self.reader
    }

    // ---------------------------------------------------------------- 管理员

    /// 是否尚未完成首次设置。
    pub async fn needs_setup(&self) -> Result<bool> {
        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM admin_users")
            .fetch_one(&self.pool)
            .await?;
        Ok(count == 0)
    }

    /// 创建首个管理员。已存在管理员时拒绝，防止设置接口被重复调用。
    pub async fn create_admin(&self, username: &str, password_hash: &str) -> Result<()> {
        let now = now_unix();
        let affected = sqlx::query(
            "INSERT INTO admin_users (id, username, password_hash, created_at, updated_at)
             SELECT ?, ?, ?, ?, ? WHERE NOT EXISTS (SELECT 1 FROM admin_users)",
        )
        .bind(new_id("adm"))
        .bind(username)
        .bind(password_hash)
        .bind(now)
        .bind(now)
        .execute(&self.pool)
        .await?
        .rows_affected();

        if affected == 0 {
            bail!("管理员已存在，首次设置只能执行一次");
        }
        Ok(())
    }

    /// 取出管理员的密码哈希，供登录校验使用。
    pub async fn admin_password_hash(&self, username: &str) -> Result<Option<String>> {
        Ok(
            sqlx::query_scalar("SELECT password_hash FROM admin_users WHERE username = ?")
                .bind(username)
                .fetch_optional(&self.pool)
                .await?,
        )
    }

    /// 覆盖管理员的密码哈希。返回是否真的改到了一行。
    pub async fn update_admin_password(&self, username: &str, password_hash: &str) -> Result<bool> {
        let affected = sqlx::query(
            "UPDATE admin_users SET password_hash = ?, updated_at = ? WHERE username = ?",
        )
        .bind(password_hash)
        .bind(now_unix())
        .bind(username)
        .execute(&self.pool)
        .await?
        .rows_affected();
        Ok(affected > 0)
    }

    /// 读取一条应用级设置（后台可改的系统参数）。
    pub async fn app_setting(&self, key: &str) -> Result<Option<String>> {
        Ok(
            sqlx::query_scalar("SELECT value FROM app_settings WHERE key = ?")
                .bind(key)
                .fetch_optional(&self.pool)
                .await?,
        )
    }

    /// 单条 SQL 原子读取两条应用级设置（保证地址与令牌配对一致性）。
    pub async fn app_settings_pair(
        &self,
        key_a: &str,
        key_b: &str,
    ) -> Result<(Option<String>, Option<String>)> {
        let rows: Vec<(String, String)> =
            sqlx::query_as("SELECT key, value FROM app_settings WHERE key IN (?, ?)")
                .bind(key_a)
                .bind(key_b)
                .fetch_all(&self.pool)
                .await?;
        let mut val_a = None;
        let mut val_b = None;
        for (k, v) in rows {
            if k == key_a {
                val_a = Some(v);
            } else if k == key_b {
                val_b = Some(v);
            }
        }
        Ok((val_a, val_b))
    }

    /// 写入一条应用级设置。
    pub async fn set_app_setting(&self, key: &str, value: &str) -> Result<()> {
        sqlx::query(
            "INSERT INTO app_settings (key, value, updated_at) VALUES (?, ?, ?)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at",
        )
        .bind(key)
        .bind(value)
        .bind(now_unix())
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// 在单个写事务内原子写入一至两条应用级设置（保证地址与令牌配对一致性）。
    pub async fn set_app_settings_atomic(&self, pairs: &[(&str, &str)]) -> Result<()> {
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        let now = now_unix();
        for (key, value) in pairs {
            sqlx::query(
                "INSERT INTO app_settings (key, value, updated_at) VALUES (?, ?, ?)
                 ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at",
            )
            .bind(*key)
            .bind(*value)
            .bind(now)
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    // ------------------------------------------------------- 托管后台任务

    /// 写入或更新一条托管后台任务（计划 §29.1）。
    pub async fn upsert_background_task(&self, task: &BackgroundTaskRow) -> Result<()> {
        let oversized = task
            .sealed_output
            .as_ref()
            .is_some_and(|body| body.len() > MAX_RESPONSE_STATE_BODY);
        let (status, error_code, sealed_output) = if oversized {
            tracing::warn!(
                id = %task.id,
                bytes = task.sealed_output.as_ref().map_or(0, Vec::len),
                limit = MAX_RESPONSE_STATE_BODY,
                "托管后台任务输出超过存储上限，标记任务失败以避免返回空完成态"
            );
            let next_status = if task.status == "completed" {
                "failed"
            } else {
                task.status.as_str()
            };
            let next_error = task
                .error_code
                .as_deref()
                .unwrap_or("output_too_large")
                .to_string();
            (next_status, Some(next_error), None)
        } else {
            (
                task.status.as_str(),
                task.error_code.clone(),
                task.sealed_output.as_ref(),
            )
        };
        sqlx::query(
            "INSERT INTO background_tasks (id, group_id, logical_model, account_id, target_id,
                status, upstream_id, created_at, heartbeat_at, finished_at, error_code,
                sealed_output, expires_at)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
             ON CONFLICT(id) DO UPDATE SET
                status = excluded.status,
                upstream_id = COALESCE(excluded.upstream_id, background_tasks.upstream_id),
                heartbeat_at = excluded.heartbeat_at,
                finished_at = excluded.finished_at,
                error_code = excluded.error_code,
                sealed_output = CASE
                    WHEN excluded.status = 'failed' AND excluded.error_code = 'output_too_large' THEN NULL
                    ELSE COALESCE(excluded.sealed_output, background_tasks.sealed_output)
                END",
        )
        .bind(&task.id)
        .bind(&task.group_id)
        .bind(&task.logical_model)
        .bind(&task.account_id)
        .bind(&task.target_id)
        .bind(status)
        .bind(&task.upstream_id)
        .bind(task.created_at)
        .bind(task.heartbeat_at)
        .bind(task.finished_at)
        .bind(&error_code)
        .bind(sealed_output)
        .bind(task.expires_at)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// 读取一条托管后台任务；分组不匹配时视为不存在（§26.8 的跨组隔离）。
    pub async fn background_task(
        &self,
        id: &str,
        group_id: &str,
    ) -> Result<Option<BackgroundTaskRow>> {
        let row = sqlx::query("SELECT * FROM background_tasks WHERE id = ? AND group_id = ?")
            .bind(id)
            .bind(group_id)
            .fetch_optional(&self.pool)
            .await?;
        row.map(|row| background_task_row(&row)).transpose()
    }

    /// 按 ID 读取一条托管后台任务，不限制分组。
    ///
    /// **只给任务执行器内部使用**：执行器已经知道这条任务的归属，而面向客户端的
    /// 查询必须走带 `group_id` 的版本（§26.8 的跨组隔离）。
    pub async fn background_task_all_groups(&self, id: &str) -> Result<Option<BackgroundTaskRow>> {
        let row = sqlx::query("SELECT * FROM background_tasks WHERE id = ?")
            .bind(id)
            .fetch_optional(&self.pool)
            .await?;
        row.map(|row| background_task_row(&row)).transpose()
    }

    /// 列出所有需要恢复的遗留任务：还在 queued/running 但没有心跳推进的。
    ///
    /// 进程重启后由启动流程调用，把它们标记为 interrupted（或按上游状态重绑），
    /// 绝不留下永远 in_progress 的假任务（计划 §29.1）。
    pub async fn stall_background_tasks(&self, stale_before: i64, finished_at: i64) -> Result<u64> {
        let affected = sqlx::query(
            "UPDATE background_tasks
             SET status = 'interrupted', finished_at = ?, heartbeat_at = ?,
                 error_code = 'gateway_restart'
             WHERE status IN ('queued', 'running') AND heartbeat_at <= ?",
        )
        .bind(finished_at)
        .bind(finished_at)
        .bind(stale_before)
        .execute(&self.pool)
        .await?
        .rows_affected();
        Ok(affected)
    }

    /// 删除一条托管任务（客户端 DELETE 用；分组不匹配时视为不存在）。
    pub async fn delete_background_task(&self, id: &str, group_id: &str) -> Result<bool> {
        let affected = sqlx::query("DELETE FROM background_tasks WHERE id = ? AND group_id = ?")
            .bind(id)
            .bind(group_id)
            .execute(&self.pool)
            .await?
            .rows_affected();
        Ok(affected > 0)
    }

    /// 删除过期的托管后台任务。
    pub async fn prune_background_tasks(&self, now: i64, batch: i64) -> Result<u64> {
        let affected = sqlx::query(
            "DELETE FROM background_tasks WHERE id IN
                (SELECT id FROM background_tasks WHERE expires_at < ? LIMIT ?)",
        )
        .bind(now)
        .bind(batch)
        .execute(&self.pool)
        .await?
        .rows_affected();
        Ok(affected)
    }

    // ---------------------------------------------------------- Responses 状态

    /// 写入一条 Responses 状态链记录。gateway_id 是主键，重复写入覆盖旧值。
    ///
    /// 可重放正文超过 [`MAX_RESPONSE_STATE_BODY`] 时不保存正文，只保留最小定位
    /// 映射（§15.2）：单条几十 MB 的正文足以让库与备份失控，而失去的只是
    /// "换账号重放"这一种能力，原生续接仍然可用。
    pub async fn upsert_response_state(&self, state: &ResponseStateRow) -> Result<()> {
        let mut conn = self.pool.acquire().await?;
        Self::upsert_response_state_on(&mut conn, state).await
    }

    /// 在单次写事务中批量写入多条 Responses 状态链记录，显著压低高吞吐下的 WAL 写放大与写锁争抢。
    pub async fn upsert_response_states(&self, states: &[&ResponseStateRow]) -> Result<()> {
        if states.is_empty() {
            return Ok(());
        }
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        for state in states {
            Self::upsert_response_state_on(&mut tx, state).await?;
        }
        tx.commit().await?;
        Ok(())
    }

    async fn upsert_response_state_on(
        conn: &mut sqlx::SqliteConnection,
        state: &ResponseStateRow,
    ) -> Result<()> {
        let sealed_body = match &state.sealed_body {
            Some(body) if body.len() > MAX_RESPONSE_STATE_BODY => {
                tracing::warn!(
                    gateway_id = %state.gateway_id,
                    bytes = body.len(),
                    limit = MAX_RESPONSE_STATE_BODY,
                    "Responses 状态正文超过上限，只保存最小定位映射"
                );
                None
            }
            other => other.as_ref(),
        };
        sqlx::query(
            "INSERT OR REPLACE INTO response_states (gateway_id, group_id, logical_model,
                account_id, target_id, key_id, endpoint, upstream_id, sealed_body, protocol,
                created_at, expires_at)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(&state.gateway_id)
        .bind(&state.group_id)
        .bind(&state.logical_model)
        .bind(&state.account_id)
        .bind(&state.target_id)
        .bind(&state.key_id)
        .bind(&state.endpoint)
        .bind(&state.upstream_id)
        .bind(sealed_body)
        .bind(&state.protocol)
        .bind(state.created_at)
        .bind(state.expires_at)
        .execute(conn)
        .await
        .context("写入 Responses 状态失败")?;
        Ok(())
    }

    /// 按网关 ID 读取一条状态。分组不匹配一律按不存在处理（§26.8）。
    pub async fn response_state(
        &self,
        gateway_id: &str,
        group_id: &str,
    ) -> Result<Option<ResponseStateRow>> {
        let row =
            sqlx::query("SELECT * FROM response_states WHERE gateway_id = ? AND group_id = ?")
                .bind(gateway_id)
                .bind(group_id)
                .fetch_optional(&self.reader)
                .await?;
        row.map(Self::response_state_row).transpose()
    }

    fn response_state_row(row: sqlx::sqlite::SqliteRow) -> Result<ResponseStateRow> {
        Ok(ResponseStateRow {
            gateway_id: row.try_get("gateway_id")?,
            group_id: row.try_get("group_id")?,
            logical_model: row.try_get("logical_model")?,
            account_id: row.try_get("account_id")?,
            target_id: row.try_get("target_id")?,
            key_id: row.try_get("key_id")?,
            endpoint: row.try_get("endpoint")?,
            upstream_id: row.try_get("upstream_id")?,
            sealed_body: row.try_get("sealed_body")?,
            protocol: row.try_get("protocol")?,
            created_at: row.try_get("created_at")?,
            expires_at: row.try_get("expires_at")?,
        })
    }

    /// 删除一条 Responses 状态（本地正文、索引与映射一起消失，§15.2）。
    pub async fn delete_response_state(&self, gateway_id: &str, group_id: &str) -> Result<bool> {
        let affected =
            sqlx::query("DELETE FROM response_states WHERE gateway_id = ? AND group_id = ?")
                .bind(gateway_id)
                .bind(group_id)
                .execute(&self.pool)
                .await?
                .rows_affected();
        Ok(affected > 0)
    }

    /// 清理已过期的 Responses 状态。
    ///
    /// 分批删除：一条 DELETE 删几十万行会长时间占着写锁，请求记录与状态链的
    /// 写入都得排在后面。调用方循环到返回值小于 `batch` 为止。
    pub async fn prune_response_states(&self, older_than: i64, batch: i64) -> Result<u64> {
        let affected = sqlx::query(
            "DELETE FROM response_states WHERE rowid IN
                (SELECT rowid FROM response_states WHERE expires_at < ? LIMIT ?)",
        )
        .bind(older_than)
        .bind(batch)
        .execute(&self.pool)
        .await?
        .rows_affected();
        Ok(affected)
    }

    /// 当前未过期的 Responses 状态条数，供概览页展示。
    pub async fn count_response_states(&self, now: i64) -> Result<i64> {
        Ok(
            sqlx::query_scalar("SELECT COUNT(*) FROM response_states WHERE expires_at >= ?")
                .bind(now)
                .fetch_one(&self.pool)
                .await?,
        )
    }

    // ---------------------------------------------------------- 异步生图任务

    /// 记下"这个上游任务 ID 是哪个账号接的单"（§14.9）。
    ///
    /// 冲突目标就是主键 (group_id, account_id, task_id)：同一个分组、同一个账号
    /// 重复下单同一 ID 才谈得上覆盖，别的分组 / 账号的行动不到。
    pub async fn upsert_image_task(&self, task: &ImageTaskRow) -> Result<()> {
        sqlx::query(
            "INSERT OR REPLACE INTO image_tasks
                (task_id, group_id, account_id, target_id, upstream_model, key_digest,
                 created_at, expires_at)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(&task.task_id)
        .bind(&task.group_id)
        .bind(&task.account_id)
        .bind(&task.target_id)
        .bind(&task.upstream_model)
        .bind(&task.key_digest)
        .bind(task.created_at)
        .bind(task.expires_at)
        .execute(&self.pool)
        .await
        .context("写入异步生图任务定位失败")?;
        Ok(())
    }

    /// 按分组 + 任务 ID 读回接单账号（§26.8、§14.9）。
    ///
    /// 分组条件写在 SQL 里而不是读回来再比：主键含 group_id 之后，同一个上游
    /// 任务 ID 在**多个分组**下可以各有一行，只按 task_id 查会拿到不确定的
    /// 那一条——别的分组的轮询就可能撞见本组的行。带上 group_id 之后，
    /// "不属于当前分组"与"查不到"天然就是同一个结果，不需要再区分。
    ///
    /// **过期即查不到**：清理是每 600 秒一轮的后台任务，只靠它会让一条记录在
    /// 到期后多存活最多 10 分钟，而文档承诺的是"过期就按任务不存在处理"。
    /// 这里在读取时按 now 判一次，惰性过期与后台清理互为兜底。
    pub async fn image_task(
        &self,
        group_id: &str,
        task_id: &str,
        now: i64,
    ) -> Result<Option<ImageTaskRow>> {
        let row = sqlx::query(
            "SELECT * FROM image_tasks
             WHERE group_id = ? AND task_id = ? AND expires_at > ?",
        )
        .bind(group_id)
        .bind(task_id)
        .bind(now)
        .fetch_optional(&self.pool)
        .await?;
        row.map(Self::image_task_row).transpose()
    }

    fn image_task_row(row: sqlx::sqlite::SqliteRow) -> Result<ImageTaskRow> {
        Ok(ImageTaskRow {
            task_id: row.try_get("task_id")?,
            group_id: row.try_get("group_id")?,
            account_id: row.try_get("account_id")?,
            target_id: row.try_get("target_id")?,
            upstream_model: row.try_get("upstream_model")?,
            key_digest: row.try_get("key_digest")?,
            created_at: row.try_get("created_at")?,
            expires_at: row.try_get("expires_at")?,
        })
    }

    /// 清理已过期的任务定位记录。
    pub async fn prune_image_tasks(&self, older_than: i64, batch: i64) -> Result<u64> {
        let affected = sqlx::query(
            "DELETE FROM image_tasks WHERE rowid IN
                (SELECT rowid FROM image_tasks WHERE expires_at < ? LIMIT ?)",
        )
        .bind(older_than)
        .bind(batch)
        .execute(&self.pool)
        .await?
        .rows_affected();
        Ok(affected)
    }

    // -------------------------------------------------------- 统一上游资源亲和定位

    /// 写入或更新一条上游异步/有状态资源的定位记录（主键 `(group_id, kind, resource_id)`）。
    pub async fn upsert_upstream_resource(&self, row: &UpstreamResourceRow) -> Result<()> {
        sqlx::query(
            "INSERT OR REPLACE INTO upstream_resources
                (group_id, kind, resource_id, account_id, target_id, key_digest,
                 logical_model, upstream_model, protocol, endpoint, meta_json,
                 created_at, expires_at)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(&row.group_id)
        .bind(&row.kind)
        .bind(&row.resource_id)
        .bind(&row.account_id)
        .bind(&row.target_id)
        .bind(&row.key_digest)
        .bind(&row.logical_model)
        .bind(&row.upstream_model)
        .bind(&row.protocol)
        .bind(&row.endpoint)
        .bind(&row.meta_json)
        .bind(row.created_at)
        .bind(row.expires_at)
        .execute(&self.pool)
        .await
        .context("写入上游资源定位失败")?;
        Ok(())
    }

    /// 按 `(group_id, kind, resource_id)` 查询尚未过期的资源定位记录（惰性过期）。
    pub async fn lookup_upstream_resource(
        &self,
        group_id: &str,
        kind: &str,
        resource_id: &str,
        now: i64,
    ) -> Result<Option<UpstreamResourceRow>> {
        let row = sqlx::query(
            "SELECT * FROM upstream_resources
              WHERE group_id = ? AND kind = ? AND resource_id = ? AND expires_at > ?",
        )
        .bind(group_id)
        .bind(kind)
        .bind(resource_id)
        .bind(now)
        .fetch_optional(&self.reader)
        .await?;
        row.map(Self::upstream_resource_row).transpose()
    }

    /// 仅更新已存在资源定位记录的 `meta_json`（不插入新行，防止并发 DELETE 后旧轮询结果复活定位）。
    pub async fn update_upstream_resource_meta(
        &self,
        group_id: &str,
        kind: &str,
        resource_id: &str,
        account_id: &str,
        meta_json: Option<&str>,
    ) -> Result<bool> {
        let affected = sqlx::query(
            "UPDATE upstream_resources
                SET meta_json = ?
              WHERE group_id = ? AND kind = ? AND resource_id = ? AND account_id = ?",
        )
        .bind(meta_json)
        .bind(group_id)
        .bind(kind)
        .bind(resource_id)
        .bind(account_id)
        .execute(&self.pool)
        .await
        .context("更新上游资源元数据失败")?
        .rows_affected();
        Ok(affected > 0)
    }

    /// 删除指定分组与账号下的资源定位记录（附带 `account_id` 避免旧 DELETE 误删同键新定位）。
    pub async fn delete_upstream_resource(
        &self,
        group_id: &str,
        kind: &str,
        resource_id: &str,
        account_id: &str,
    ) -> Result<bool> {
        let affected = sqlx::query(
            "DELETE FROM upstream_resources
              WHERE group_id = ? AND kind = ? AND resource_id = ? AND account_id = ?",
        )
        .bind(group_id)
        .bind(kind)
        .bind(resource_id)
        .bind(account_id)
        .execute(&self.pool)
        .await?
        .rows_affected();
        Ok(affected > 0)
    }

    /// 列出指定分组与类别下尚未过期的近期资源（按 `(created_at DESC, resource_id DESC)` 稳定游标分页）。
    pub async fn list_upstream_resources(
        &self,
        group_id: &str,
        kind: &str,
        now: i64,
        limit: i64,
        after_id: Option<&str>,
    ) -> Result<Vec<UpstreamResourceRow>> {
        let rows = if let Some(cursor_id) = after_id.map(str::trim).filter(|id| !id.is_empty()) {
            let cursor_created: Option<i64> = sqlx::query_scalar(
                "SELECT created_at FROM upstream_resources
                  WHERE group_id = ? AND kind = ? AND resource_id = ?",
            )
            .bind(group_id)
            .bind(kind)
            .bind(cursor_id)
            .fetch_optional(&self.reader)
            .await?;
            let Some(cursor_created) = cursor_created else {
                return Ok(Vec::new());
            };
            sqlx::query(
                "SELECT * FROM upstream_resources
                  WHERE group_id = ? AND kind = ? AND expires_at > ?
                    AND (created_at < ? OR (created_at = ? AND resource_id < ?))
                  ORDER BY created_at DESC, resource_id DESC
                  LIMIT ?",
            )
            .bind(group_id)
            .bind(kind)
            .bind(now)
            .bind(cursor_created)
            .bind(cursor_created)
            .bind(cursor_id)
            .bind(limit.max(0))
            .fetch_all(&self.reader)
            .await?
        } else {
            sqlx::query(
                "SELECT * FROM upstream_resources
                  WHERE group_id = ? AND kind = ? AND expires_at > ?
                  ORDER BY created_at DESC, resource_id DESC
                  LIMIT ?",
            )
            .bind(group_id)
            .bind(kind)
            .bind(now)
            .bind(limit.max(0))
            .fetch_all(&self.reader)
            .await?
        };
        rows.into_iter().map(Self::upstream_resource_row).collect()
    }

    /// 分批清理已过期的上游资源定位记录。
    pub async fn prune_expired_upstream_resources(
        &self,
        older_than: i64,
        batch: i64,
    ) -> Result<u64> {
        let affected = sqlx::query(
            "DELETE FROM upstream_resources WHERE rowid IN
                (SELECT rowid FROM upstream_resources WHERE expires_at < ? LIMIT ?)",
        )
        .bind(older_than)
        .bind(batch)
        .execute(&self.pool)
        .await?
        .rows_affected();
        Ok(affected)
    }

    fn upstream_resource_row(row: sqlx::sqlite::SqliteRow) -> Result<UpstreamResourceRow> {
        Ok(UpstreamResourceRow {
            group_id: row.try_get("group_id")?,
            kind: row.try_get("kind")?,
            resource_id: row.try_get("resource_id")?,
            account_id: row.try_get("account_id")?,
            target_id: row.try_get("target_id")?,
            key_digest: row.try_get("key_digest")?,
            logical_model: row.try_get("logical_model")?,
            upstream_model: row.try_get("upstream_model")?,
            protocol: row.try_get("protocol")?,
            endpoint: row.try_get("endpoint")?,
            meta_json: row.try_get("meta_json")?,
            created_at: row.try_get("created_at")?,
            expires_at: row.try_get("expires_at")?,
        })
    }

    /// 该账号各逻辑模型最近一段时间内的请求次数（§16.3 的取消勾选警告）。
    pub async fn recent_request_counts_by_account(
        &self,
        account_id: &str,
        since: i64,
    ) -> Result<Vec<(String, i64)>> {
        let rows = sqlx::query(
            "SELECT logical_model, COUNT(*) AS calls FROM request_records
             WHERE account_id = ? AND started_at >= ? GROUP BY logical_model",
        )
        .bind(account_id)
        .bind(since)
        .fetch_all(&self.pool)
        .await?;
        rows.iter()
            .map(|row| Ok((row.try_get("logical_model")?, row.try_get("calls")?)))
            .collect()
    }

    // ------------------------------------------------------------ 请求元数据

    /// 批量写入请求元数据。由后台任务调用，不在热路径上（§19.4）。
    pub async fn insert_request_records(&self, records: &[RequestRecord]) -> Result<()> {
        if records.is_empty() {
            return Ok(());
        }
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        for record in records {
            // 绝大多数记录都是全新的 request_id：先走 INSERT OR IGNORE，只有撞主键覆写时才
            // 替换主行并清理旧尝试明细，避免每条新请求白做一次 request_attempts DELETE 查找。
            let inserted = Self::exec_request_record_insert(&mut tx, false, record).await?;
            if inserted == 0 {
                Self::exec_request_record_insert(&mut tx, true, record).await?;
                sqlx::query("DELETE FROM request_attempts WHERE request_id = ?")
                    .bind(&record.request_id)
                    .execute(&mut *tx)
                    .await?;
            }
            for attempt in &record.attempts_detail {
                sqlx::query(
                    "INSERT INTO request_attempts (request_id, seq, target_id, account_id,
                        upstream_model, endpoint, started_at, duration_ms, outcome,
                        error_code, upstream_status, effort, counts_against_budget,
                        key_id, key_label)
                     VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                )
                .bind(&record.request_id)
                .bind(attempt.seq)
                .bind(&attempt.target_id)
                .bind(&attempt.account_id)
                .bind(&attempt.upstream_model)
                .bind(&attempt.endpoint)
                .bind(attempt.started_at)
                .bind(attempt.duration_ms)
                .bind(&attempt.outcome)
                .bind(&attempt.error_code)
                .bind(attempt.upstream_status)
                .bind(&attempt.effort)
                .bind(attempt.counts_against_budget)
                .bind(&attempt.key_id)
                .bind(&attempt.key_label)
                .execute(&mut *tx)
                .await?;
            }
        }
        tx.commit().await?;
        Ok(())
    }

    async fn exec_request_record_insert(
        conn: &mut sqlx::SqliteConnection,
        replace: bool,
        record: &RequestRecord,
    ) -> Result<u64> {
        let sql = if replace {
            "INSERT OR REPLACE INTO request_records (request_id, started_at, duration_ms,
                protocol, streaming, group_id, logical_model, target_id, account_id,
                upstream_model, request_bytes, upstream_status, http_status, error_code,
                endpoint, degraded,
                effective_multiplier, cheapest_multiplier, dearest_multiplier,
                effective_call_price, cheapest_call_price, dearest_call_price,
                attempts, queued_ms, sticky_hit, sticky_kept,
                first_token_ms, input_tokens, output_tokens, config_version,
                sticky_wait_ms, sticky_freshness, sticky_origin, output_tps, multiplier_source,
                quota_status, filter_summary, filter_details, selected_layer,
                cache_read_tokens, cache_write_tokens, reasoning_tokens,
                key_id, key_label, effort_retries)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
        } else {
            "INSERT OR IGNORE INTO request_records (request_id, started_at, duration_ms,
                protocol, streaming, group_id, logical_model, target_id, account_id,
                upstream_model, request_bytes, upstream_status, http_status, error_code,
                endpoint, degraded,
                effective_multiplier, cheapest_multiplier, dearest_multiplier,
                effective_call_price, cheapest_call_price, dearest_call_price,
                attempts, queued_ms, sticky_hit, sticky_kept,
                first_token_ms, input_tokens, output_tokens, config_version,
                sticky_wait_ms, sticky_freshness, sticky_origin, output_tps, multiplier_source,
                quota_status, filter_summary, filter_details, selected_layer,
                cache_read_tokens, cache_write_tokens, reasoning_tokens,
                key_id, key_label, effort_retries)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
        };
        let done = sqlx::query(sql)
            .bind(&record.request_id)
            .bind(record.started_at)
            .bind(record.duration_ms)
            .bind(record.protocol.as_str())
            .bind(record.streaming)
            .bind(&record.group_id)
            .bind(&record.logical_model)
            .bind(&record.target_id)
            .bind(&record.account_id)
            .bind(&record.upstream_model)
            .bind(record.request_bytes)
            .bind(record.upstream_status)
            .bind(record.http_status)
            .bind(&record.error_code)
            .bind(&record.endpoint)
            .bind(&record.degraded)
            .bind(record.effective_multiplier.map(Multiplier::raw))
            .bind(record.cheapest_multiplier.map(Multiplier::raw))
            .bind(record.dearest_multiplier.map(Multiplier::raw))
            .bind(record.effective_call_price.map(Multiplier::raw))
            .bind(record.cheapest_call_price.map(Multiplier::raw))
            .bind(record.dearest_call_price.map(Multiplier::raw))
            .bind(record.attempts)
            .bind(record.queued_ms)
            .bind(record.sticky_hit)
            .bind(record.sticky_kept)
            .bind(record.first_token_ms)
            .bind(record.input_tokens)
            .bind(record.output_tokens)
            .bind(record.config_version)
            .bind(record.sticky_wait_ms)
            .bind(record.sticky_freshness)
            .bind(&record.sticky_origin)
            .bind(record.output_tps)
            .bind(&record.multiplier_source)
            .bind(&record.quota_status)
            .bind(&record.filter_summary)
            .bind(&record.filter_details)
            .bind(record.selected_layer)
            .bind(record.cache_read_tokens)
            .bind(record.cache_write_tokens)
            .bind(record.reasoning_tokens)
            .bind(&record.key_id)
            .bind(&record.key_label)
            .bind(record.effort_retries)
            .execute(conn)
            .await?;
        Ok(done.rows_affected())
    }

    /// 分页读取请求元数据，按开始时间倒序；尝试明细一并带出（§6.6）。
    pub async fn list_request_records(
        &self,
        limit: i64,
        offset: i64,
    ) -> Result<Vec<RequestRecord>> {
        Ok(self
            .list_request_records_filtered(&RequestFilter::default(), limit, offset)
            .await?
            .0)
    }

    /// 带筛选的分页查询，返回（本页记录, 命中总数）（§6.6）。
    pub async fn list_request_records_filtered(
        &self,
        filter: &RequestFilter,
        limit: i64,
        offset: i64,
    ) -> Result<(Vec<RequestRecord>, i64)> {
        // 列表、尝试和总数共用一个只读快照。用于排序的列名和方向均来自枚举。
        let mut tx = self.reader.begin().await?;
        let column = match filter.sort_by {
            RequestSort::StartedAt => "started_at",
            RequestSort::DurationMs => "duration_ms",
            RequestSort::HttpStatus => "http_status",
        };
        let order = match filter.sort_dir {
            SortDirection::Asc => " ASC",
            SortDirection::Desc => " DESC",
        };
        let limit = limit.clamp(1, 500);
        let offset = offset.max(0);
        let mut query = sqlx::QueryBuilder::new("SELECT * FROM request_records");
        push_request_filter(&mut query, filter);
        query.push(" ORDER BY ").push(column).push(order);
        if filter.sort_by != RequestSort::StartedAt {
            query.push(", started_at DESC");
        }
        query
            .push(", rowid")
            .push(order)
            .push(" LIMIT ")
            .push_bind(limit)
            .push(" OFFSET ")
            .push_bind(offset);
        let rows = query.build().fetch_all(&mut *tx).await?;
        let mut records: Vec<RequestRecord> =
            rows.iter().map(row_to_record).collect::<Result<_>>()?;
        Self::attach_attempts(&mut tx, &mut records).await?;
        // 单页或最后一个非空页已经知道准确总数。越界空页仍要查总数供界面纠正页码。
        let total = if records.len() < limit as usize && (offset == 0 || !records.is_empty()) {
            offset + records.len() as i64
        } else {
            let mut counter = sqlx::QueryBuilder::new("SELECT COUNT(*) FROM request_records");
            push_request_filter(&mut counter, filter);
            counter.build_query_scalar().fetch_one(&mut *tx).await?
        };
        tx.commit().await?;
        Ok((records, total))
    }

    /// 同一个只读快照提供总数、趋势、近期记录和故障分布。仅失败分布需要回表，
    /// 利用失败部分索引，不扫描成功请求的模型、分组或尝试明细。
    pub async fn overview_stats(
        &self,
        since: i64,
        now: i64,
        bucket_secs: i64,
    ) -> Result<OverviewStats> {
        let bucket = bucket_secs.max(1);
        let mut tx = self.reader.begin().await?;
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT (started_at / ?) * ? AS bucket, COUNT(*) AS requests,
                    SUM(CASE WHEN {SUCCESS} THEN 1 ELSE 0 END) AS success,
                    SUM(CASE WHEN error_code = 'queue_timeout' THEN 1 ELSE 0 END) AS queue_timeouts,
                    SUM(CASE WHEN error_code = 'client_gone' THEN 1 ELSE 0 END) AS disconnected,
                    SUM(duration_ms) AS elapsed
             FROM request_records WHERE started_at BETWEEN ? AND ? GROUP BY bucket"
        )))
        .bind(bucket)
        .bind(bucket)
        .bind(since)
        .bind(now)
        .fetch_all(&mut *tx)
        .await?;
        let mut stats = OverviewStats::default();
        let mut elapsed = 0_i64;
        let mut buckets = std::collections::BTreeMap::new();
        for row in rows {
            let requests = row.try_get::<i64, _>("requests")?;
            let success = row.try_get::<i64, _>("success")?;
            stats.total += requests;
            stats.success += success;
            stats.queue_timeouts += row.try_get::<i64, _>("queue_timeouts")?;
            let disconnected = row.try_get::<i64, _>("disconnected")?;
            stats.disconnected += disconnected;
            elapsed += row.try_get::<i64, _>("elapsed")?;
            buckets.insert(
                row.try_get::<i64, _>("bucket")?,
                (requests, success, disconnected),
            );
        }
        stats.trend = fill_trend(since, now, bucket, &buckets);
        if stats.total > 0 {
            stats.avg_latency_ms = Some(elapsed / stats.total);
            let mut durations: Vec<i64> = sqlx::query_scalar(
                "SELECT duration_ms FROM request_records WHERE started_at BETWEEN ? AND ?
                 ORDER BY started_at DESC, rowid DESC LIMIT 2000",
            )
            .bind(since)
            .bind(now)
            .fetch_all(&mut *tx)
            .await?;
            durations.sort_unstable();
            stats.latency_samples = durations.len();
            stats.p50_latency_ms = percentile(&durations, 0.5);
            stats.p95_latency_ms = percentile(&durations, 0.95);
            stats.recent_requests = sqlx::query_as(
                "SELECT request_id, started_at, logical_model, protocol, streaming, duration_ms, http_status, error_code, attempts
                 FROM request_records WHERE started_at BETWEEN ? AND ?
                 ORDER BY started_at DESC, rowid DESC LIMIT 6",
            ).bind(since).bind(now).fetch_all(&mut *tx).await?;
        }
        if stats.total > stats.success {
            stats.recent_errors = sqlx::query_as(
                "SELECT request_id, started_at, logical_model, target_id, http_status, error_code
                 FROM request_records WHERE started_at BETWEEN ? AND ?
                   AND (http_status < 200 OR http_status >= 300 OR error_code IS NOT NULL)
                 ORDER BY started_at DESC, rowid DESC LIMIT 5",
            )
            .bind(since)
            .bind(now)
            .fetch_all(&mut *tx)
            .await?;
            stats.failure_groups = sqlx::query_as(
                "SELECT group_id, logical_model, http_status, error_code,
                        COUNT(*) AS failures, MAX(started_at) AS last_at
                 FROM request_records WHERE started_at BETWEEN ? AND ?
                   AND (http_status < 200 OR http_status >= 300 OR error_code IS NOT NULL)
                   AND error_code IS NOT 'client_gone'
                 GROUP BY group_id, logical_model, http_status, error_code
                 ORDER BY failures DESC, last_at DESC, group_id, logical_model, http_status, error_code LIMIT 5",
            ).bind(since).bind(now).fetch_all(&mut *tx).await?;
        }
        tx.commit().await?;
        Ok(stats)
    }

    /// 最近配置变化（§6.2）：来源是管理员审计日志。
    ///
    /// 只算真正改配置的动作：测试连接、刷新倍率与拉模型列表也进审计，但它们不是
    /// "最近的配置变更"，混进去会把真正的改动挤出这个只有几行的列表。
    ///
    /// 查看 Key 明文（`reveal_account_key`）同样不算变更，而且要按"谁在什么时候
    /// 看过哪把 Key"单独去查——把它混进这个列表只会把它埋掉。
    pub async fn recent_audit(&self, limit: i64) -> Result<Vec<AuditEntry>> {
        let rows = sqlx::query(
            "SELECT occurred_at, actor, action, object, result
             FROM admin_audit_log
             WHERE action NOT IN ('test_account', 'refresh_multiplier',
                                  'refresh_all_multipliers', 'refresh_account_models',
                                  'refresh_account_call_prices', 'sync_account_models',
                                  'sync_all_account_models', 'reveal_account_key')
             ORDER BY occurred_at DESC LIMIT ?",
        )
        .bind(limit.clamp(1, 50))
        .fetch_all(&self.pool)
        .await?;
        rows.iter()
            .map(|row| {
                Ok(AuditEntry {
                    occurred_at: row.try_get("occurred_at")?,
                    actor: row.try_get("actor")?,
                    action: row.try_get("action")?,
                    object: row.try_get("object")?,
                    result: row.try_get("result")?,
                })
            })
            .collect()
    }

    /// 把这一页请求的尝试明细一次性查出来并挂回去（避免逐行 N+1 查询）。
    async fn attach_attempts(
        conn: &mut sqlx::SqliteConnection,
        records: &mut [RequestRecord],
    ) -> Result<()> {
        if records.is_empty() {
            return Ok(());
        }
        let placeholders = std::iter::repeat_n("?", records.len())
            .collect::<Vec<_>>()
            .join(",");
        let sql = format!(
            "SELECT * FROM request_attempts WHERE request_id IN ({placeholders}) ORDER BY request_id, seq"
        );
        // 占位符按记录数生成，值全部走 bind；禁用 statement 缓存避免动态长度撑爆缓存。
        let mut query = sqlx::query(sqlx::AssertSqlSafe(sql)).persistent(false);
        for record in records.iter() {
            query = query.bind(&record.request_id);
        }
        let rows = query.fetch_all(conn).await?;
        let mut by_request: std::collections::HashMap<String, Vec<AttemptRecord>> =
            std::collections::HashMap::new();
        for row in &rows {
            let request_id: String = row.try_get("request_id")?;
            by_request
                .entry(request_id)
                .or_default()
                .push(AttemptRecord {
                    seq: row.try_get("seq")?,
                    target_id: row.try_get("target_id")?,
                    account_id: row.try_get("account_id")?,
                    upstream_model: row.try_get("upstream_model")?,
                    endpoint: row.try_get("endpoint")?,
                    started_at: row.try_get("started_at")?,
                    duration_ms: row.try_get("duration_ms")?,
                    outcome: row.try_get("outcome")?,
                    error_code: row.try_get("error_code")?,
                    upstream_status: row.try_get("upstream_status")?,
                    effort: row.try_get("effort")?,
                    counts_against_budget: row.try_get("counts_against_budget")?,
                    key_id: row.try_get("key_id")?,
                    key_label: row.try_get("key_label")?,
                });
        }
        for record in records.iter_mut() {
            record.attempts_detail = by_request.remove(&record.request_id).unwrap_or_default();
        }
        Ok(())
    }

    /// 删除早于给定时间的请求元数据，分批执行避免长事务（§24.2）。
    pub async fn prune_request_records(&self, older_than: i64, batch: i64) -> Result<u64> {
        // 先取一批要删的 ID，主记录与尝试明细一起删，避免明细成为孤儿。
        let ids: Vec<String> = sqlx::query_scalar(
            "SELECT request_id FROM request_records WHERE started_at < ? LIMIT ?",
        )
        .bind(older_than)
        .bind(batch)
        .fetch_all(&self.pool)
        .await?;
        if ids.is_empty() {
            return Ok(0);
        }
        let placeholders = std::iter::repeat_n("?", ids.len())
            .collect::<Vec<_>>()
            .join(",");
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        // 占位符按 ID 数生成，值全部走 bind；禁用 statement 缓存。
        let mut delete_attempts = sqlx::query(sqlx::AssertSqlSafe(format!(
            "DELETE FROM request_attempts WHERE request_id IN ({placeholders})"
        )))
        .persistent(false);
        let mut delete_records = sqlx::query(sqlx::AssertSqlSafe(format!(
            "DELETE FROM request_records WHERE request_id IN ({placeholders})"
        )))
        .persistent(false);
        for id in &ids {
            delete_attempts = delete_attempts.bind(id);
            delete_records = delete_records.bind(id);
        }
        delete_attempts.execute(&mut *tx).await?;
        let affected = delete_records.execute(&mut *tx).await?.rows_affected();
        tx.commit().await?;
        Ok(affected)
    }

    /// 成本页聚合（§6.8）：按"逻辑模型 + 账号"统计成功的请求数与 Token 用量。
    ///
    /// 只统计成功请求（2xx 且无错误码）：失败请求没有产生任何上游消耗，
    /// 把它算进流量占比会扭曲加权倍率。聚合在 SQL 里完成，成本页不拉明细行。
    ///
    /// Token 口径说明：`request_records` 有意不存正文与 usage（§6.6），所以
    /// 这里的 Token 用量以响应侧上报的输出 Token 之和为准——它已经随健康
    /// 评分进入内存，但按元数据表可得的口径只有请求数。Token 列当前恒为 0，
    /// 前端在缺 Token 时退化为按请求数占比展示，绝不虚构 token 数。
    /// 一次 SQL 扫描同时聚合成本页的账号用量、倍率样本与按次价格样本，将大窗口（本月 30 天）I/O 减半。
    pub async fn cost_summary(
        &self,
        since: i64,
    ) -> Result<(
        Vec<CostUsageRow>,
        Vec<CostSampleRow>,
        Vec<CostCallSampleRow>,
    )> {
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT group_id, logical_model, account_id, effective_multiplier, effective_call_price,
                    COUNT(*) AS requests,
                    SUM(COALESCE(input_tokens, 0) + COALESCE(output_tokens, 0)) AS tokens,
                    MIN(cheapest_multiplier) AS cheapest,
                    MAX(dearest_multiplier) AS dearest,
                    MIN(cheapest_call_price) AS cheapest_call,
                    MAX(dearest_call_price) AS dearest_call
             FROM request_records
             WHERE started_at >= ? AND {SUCCESS}
               AND group_id IS NOT NULL AND logical_model IS NOT NULL
             GROUP BY group_id, logical_model, account_id, effective_multiplier, effective_call_price"
        )))
        .bind(since)
        .fetch_all(&self.reader)
        .await?;

        #[derive(Default)]
        struct SampleAcc {
            requests: i64,
            cheapest: Option<i64>,
            dearest: Option<i64>,
        }

        #[derive(Default)]
        struct UsageAcc {
            requests: i64,
            tokens: i64,
            call_requests: i64,
            call_cost_raw: i128,
        }

        let mut usage_map: std::collections::BTreeMap<(String, String, String), UsageAcc> =
            std::collections::BTreeMap::new();
        let mut sample_map: std::collections::BTreeMap<(String, String, i64), SampleAcc> =
            std::collections::BTreeMap::new();
        let mut call_sample_map: std::collections::BTreeMap<(String, String, i64), SampleAcc> =
            std::collections::BTreeMap::new();

        for row in &rows {
            let group_id: String = row.try_get("group_id")?;
            let logical_model: String = row.try_get("logical_model")?;
            let account_id: Option<String> = row.try_get("account_id")?;
            let effective_multiplier: Option<i64> = row.try_get("effective_multiplier")?;
            let effective_call_price: Option<i64> = row.try_get("effective_call_price")?;
            let requests: i64 = row.try_get("requests")?;
            let tokens: i64 = row.try_get::<Option<i64>, _>("tokens")?.unwrap_or(0);
            let cheapest: Option<i64> = row.try_get("cheapest")?;
            let dearest: Option<i64> = row.try_get("dearest")?;
            let cheapest_call: Option<i64> = row.try_get("cheapest_call")?;
            let dearest_call: Option<i64> = row.try_get("dearest_call")?;

            if let Some(account_id) = account_id {
                let entry = usage_map
                    .entry((group_id.clone(), logical_model.clone(), account_id))
                    .or_default();
                entry.requests += requests;
                entry.tokens += tokens;
                if let Some(raw_call) = effective_call_price {
                    entry.call_requests += requests;
                    entry.call_cost_raw += i128::from(raw_call) * i128::from(requests);
                }
            }
            if let Some(raw_multiplier) = effective_multiplier {
                let entry = sample_map
                    .entry((group_id.clone(), logical_model.clone(), raw_multiplier))
                    .or_default();
                entry.requests += requests;
                if let Some(c) = cheapest {
                    entry.cheapest = Some(entry.cheapest.map_or(c, |prev| prev.min(c)));
                }
                if let Some(d) = dearest {
                    entry.dearest = Some(entry.dearest.map_or(d, |prev| prev.max(d)));
                }
            }
            if let Some(raw_call) = effective_call_price {
                let entry = call_sample_map
                    .entry((group_id, logical_model, raw_call))
                    .or_default();
                entry.requests += requests;
                if let Some(c) = cheapest_call {
                    entry.cheapest = Some(entry.cheapest.map_or(c, |prev| prev.min(c)));
                }
                if let Some(d) = dearest_call {
                    entry.dearest = Some(entry.dearest.map_or(d, |prev| prev.max(d)));
                }
            }
        }

        let usage = usage_map
            .into_iter()
            .map(
                |((group_id, logical_model, account_id), acc)| CostUsageRow {
                    group_id,
                    logical_model,
                    account_id,
                    requests: acc.requests,
                    tokens: acc.tokens,
                    call_requests: acc.call_requests,
                    call_cost_raw: acc.call_cost_raw,
                },
            )
            .collect();
        let samples = sample_map
            .into_iter()
            .map(|((group_id, logical_model, raw), acc)| CostSampleRow {
                group_id,
                logical_model,
                effective_multiplier: Multiplier::from_raw(raw),
                requests: acc.requests,
                cheapest_available: acc.cheapest.map(Multiplier::from_raw),
                dearest_available: acc.dearest.map(Multiplier::from_raw),
            })
            .collect();
        let call_samples = call_sample_map
            .into_iter()
            .map(|((group_id, logical_model, raw), acc)| CostCallSampleRow {
                group_id,
                logical_model,
                effective_call_price: Multiplier::from_raw(raw),
                requests: acc.requests,
                cheapest_available: acc.cheapest.map(Multiplier::from_raw),
                dearest_available: acc.dearest.map(Multiplier::from_raw),
            })
            .collect();
        Ok((usage, samples, call_samples))
    }

    pub async fn cost_usage(&self, since: i64) -> Result<Vec<CostUsageRow>> {
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT group_id, logical_model, account_id, COUNT(*) AS requests,
                    SUM(COALESCE(input_tokens, 0) + COALESCE(output_tokens, 0)) AS tokens,
                    SUM(CASE WHEN effective_call_price IS NOT NULL THEN 1 ELSE 0 END) AS call_requests,
                    SUM(COALESCE(effective_call_price, 0)) AS call_cost_raw
             FROM request_records
             WHERE started_at >= ? AND {SUCCESS}
               AND group_id IS NOT NULL AND logical_model IS NOT NULL
               AND account_id IS NOT NULL
             GROUP BY group_id, logical_model, account_id"
        )))
        .bind(since)
        .fetch_all(&self.pool)
        .await?;
        rows.iter()
            .map(|row| {
                Ok(CostUsageRow {
                    group_id: row.try_get("group_id")?,
                    logical_model: row.try_get("logical_model")?,
                    account_id: row.try_get("account_id")?,
                    requests: row.try_get::<i64, _>("requests")?,
                    // 上游没上报 usage 的历史记录按 0 计，前端在整段区间都没有
                    // Token 时退化为请求数口径，绝不虚构 token 数（§6.8）。
                    tokens: row.try_get::<Option<i64>, _>("tokens")?.unwrap_or(0),
                    call_requests: row.try_get::<Option<i64>, _>("call_requests")?.unwrap_or(0),
                    call_cost_raw: i128::from(
                        row.try_get::<Option<i64>, _>("call_cost_raw")?.unwrap_or(0),
                    ),
                })
            })
            .collect()
    }

    /// 同一统计区间内的加权倍率素材：该区间每个成功请求的有效倍率样本。
    ///
    /// 加权均倍率必须按请求级样本平均，而不是按账号倍率平均——后者会被
    /// 流量占比扭曲（§6.8 的口径要求）。SQL 聚合给出 (模型, 倍率, 次数)。
    pub async fn cost_multiplier_samples(&self, since: i64) -> Result<Vec<CostSampleRow>> {
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            // `cheapest_multiplier` / `dearest_multiplier` 是**请求发生时**同一逻辑模型
            // 内最便宜/最贵合格目标的倍率，§11.6 记它就是为了给成本页当反事实基准：
            // 只从"实际用过的倍率"里取 min 会系统性偏低——流量从没落到最便宜的那个
            // 目标上时，算出来的"还能再省多少"就是 0，而真实优化空间大于 0（§6.8）。
            "SELECT group_id, logical_model, effective_multiplier, COUNT(*) AS requests,
                    MIN(cheapest_multiplier) AS cheapest, MAX(dearest_multiplier) AS dearest
             FROM request_records
             WHERE started_at >= ? AND {SUCCESS}
               AND group_id IS NOT NULL AND logical_model IS NOT NULL
               AND effective_multiplier IS NOT NULL
             GROUP BY group_id, logical_model, effective_multiplier"
        )))
        .bind(since)
        .fetch_all(&self.pool)
        .await?;
        rows.iter()
            .map(|row| {
                Ok(CostSampleRow {
                    group_id: row.try_get("group_id")?,
                    logical_model: row.try_get("logical_model")?,
                    effective_multiplier: Multiplier::from_raw(
                        row.try_get("effective_multiplier")?,
                    ),
                    requests: row.try_get::<i64, _>("requests")?,
                    cheapest_available: row
                        .try_get::<Option<i64>, _>("cheapest")?
                        .map(Multiplier::from_raw),
                    dearest_available: row
                        .try_get::<Option<i64>, _>("dearest")?
                        .map(Multiplier::from_raw),
                })
            })
            .collect()
    }

    // ------------------------------------------------------------ 配置备份

    // 备份提取（§23.5）：只读配置表，输出与 `BackupData` 的 JSON 字段对应。
    // 请求正文、Responses 历史、性能记录、粘性绑定与运行日志一律不进备份。

    /// 把一行备份 JSON 里必要的列取出来。
    fn backup_row(row: &sqlx::sqlite::SqliteRow, columns: &[&str]) -> Result<Value> {
        let mut object = serde_json::Map::new();
        for column in columns {
            // SQLite 的可空列要先区分 NULL，避免被解码成空字符串或 0。
            if sqlx::ValueRef::is_null(&row.try_get_raw(column)?) {
                object.insert((*column).to_string(), Value::Null);
                continue;
            }
            // SQLite 里布尔就是整数，所以 i64 分支先命中时按 0/1 写出，
            // 恢复端 bool_field 会把它读回布尔。
            if let Ok(text) = row.try_get::<String, _>(column) {
                object.insert((*column).to_string(), Value::String(text));
            } else if let Ok(number) = row.try_get::<i64, _>(column) {
                object.insert((*column).to_string(), Value::from(number));
            } else if let Ok(flag) = row.try_get::<bool, _>(column) {
                object.insert((*column).to_string(), Value::from(flag));
            } else if let Some(value) = row.try_get::<Option<String>, _>(column)? {
                object.insert((*column).to_string(), Value::String(value));
            } else {
                object.insert((*column).to_string(), Value::Null);
            }
        }
        Ok(Value::Object(object))
    }

    pub async fn backup_groups(&self) -> Result<Vec<Value>> {
        let rows = sqlx::query("SELECT * FROM groups ORDER BY created_at")
            .fetch_all(&self.pool)
            .await?;
        rows.iter()
            .map(|row| {
                Self::backup_row(
                    row,
                    &[
                        "id",
                        "name",
                        // 分组 Key 只存前缀与摘要；摘要配合随备份迁移的 pepper，
                        // 恢复后下游 Key 照常可用（§20.2、§23.5）。
                        "key_prefix",
                        "key_digest_hex",
                        "multiplier_limit",
                        "weight_multiplier",
                        "weight_reliability",
                        "weight_first_token",
                        "weight_throughput",
                        "weight_cache_hit",
                        "queue_capacity",
                        "max_wait_secs",
                        "allow_degrade",
                        "allow_managed_background",
                        "downstream_group_id",
                        "downstream_group_name",
                        "enforce_downstream_price",
                        "call_price_limit",
                        "per_call_lowest_price_first",
                        "created_at",
                    ],
                )
            })
            .collect()
    }

    pub async fn backup_accounts(&self) -> Result<Vec<Value>> {
        let rows = sqlx::query("SELECT a.*, m.management_url FROM upstream_accounts a LEFT JOIN account_management_urls m ON m.account_id = a.id ORDER BY a.created_at, a.id")
            .fetch_all(&self.pool)
            .await?;
        rows.iter()
            .map(|row| {
                Self::backup_row(
                    row,
                    &[
                        "id",
                        "group_id",
                        "name",
                        "base_url",
                        "management_url",
                        "preferred_protocol",
                        "adaptive_protocol",
                        "media_capabilities",
                        "default_priority",
                        "calibration",
                        "multiplier_mode",
                        "manual_multiplier",
                        "new_api_user_id",
                        "new_api_group",
                        "limit_rpm",
                        "limit_tpm",
                        "limit_concurrency",
                        "allow_private_network",
                        "enabled",
                        "is_backup",
                        "auto_sync",
                        "hide_original",
                        "created_at",
                    ],
                )
            })
            .collect()
    }

    /// 备份里的上游 Key 是**明文**：备份信封整体已被备份口令加密（§23.5），
    /// 恢复时用本机主密钥重新 seal。
    pub async fn backup_secrets(&self, cipher: &crate::security::Cipher) -> Result<Vec<Value>> {
        let rows = sqlx::query("SELECT * FROM upstream_secrets")
            .fetch_all(&self.pool)
            .await?;
        rows.iter()
            .map(|row| {
                let account_id: String = row.try_get("account_id")?;
                let token: Option<Vec<u8>> = row.try_get("new_api_token")?;
                let token_text = match token {
                    Some(sealed) => {
                        Some(String::from_utf8_lossy(&cipher.open(&sealed)?).into_owned())
                    }
                    None => None,
                };
                Ok(serde_json::json!({
                    "account_id": account_id,
                    "new_api_token": token_text,
                }))
            })
            .collect()
    }

    /// Key 池的备份。与 `secrets` 同理，备份里的凭据是**明文**——备份信封
    /// 整体已被备份口令加密，恢复时用本机主密钥重新 seal（§23.5）。
    pub async fn backup_account_keys(
        &self,
        cipher: &crate::security::Cipher,
    ) -> Result<Vec<Value>> {
        let rows = sqlx::query(
            "SELECT id, account_id, label, sealed_key, limit_rpm, limit_tpm,
                    limit_concurrency, enabled, created_at
               FROM upstream_account_keys ORDER BY account_id, created_at, id",
        )
        .fetch_all(&self.pool)
        .await?;
        rows.iter()
            .map(|row| {
                let sealed: Vec<u8> = row.try_get("sealed_key")?;
                let plaintext = String::from_utf8_lossy(&cipher.open(&sealed)?).into_owned();
                Ok(serde_json::json!({
                    "id": row.try_get::<String, _>("id")?,
                    "account_id": row.try_get::<String, _>("account_id")?,
                    "label": row.try_get::<String, _>("label")?,
                    "api_key": plaintext,
                    "limit_rpm": row.try_get::<Option<i64>, _>("limit_rpm")?,
                    "limit_tpm": row.try_get::<Option<i64>, _>("limit_tpm")?,
                    "limit_concurrency": row.try_get::<Option<i64>, _>("limit_concurrency")?,
                    "enabled": row.try_get::<i64, _>("enabled")? != 0,
                    "created_at": row.try_get::<i64, _>("created_at")?,
                }))
            })
            .collect()
    }

    pub async fn backup_logical_models(&self) -> Result<Vec<Value>> {
        let rows = sqlx::query("SELECT * FROM logical_models ORDER BY created_at")
            .fetch_all(&self.pool)
            .await?;
        rows.iter()
            .map(|row| {
                Self::backup_row(
                    row,
                    &[
                        "id",
                        "group_id",
                        "name",
                        "enabled",
                        "call_price_limit",
                        "created_at",
                    ],
                )
            })
            .collect()
    }

    pub async fn backup_targets(&self) -> Result<Vec<Value>> {
        let rows = sqlx::query("SELECT * FROM dispatch_targets")
            .fetch_all(&self.pool)
            .await?;
        rows.iter()
            .map(|row| {
                Self::backup_row(
                    row,
                    &[
                        "id",
                        "logical_model_id",
                        "account_id",
                        "upstream_model",
                        "limit_rpm",
                        "limit_tpm",
                        "limit_concurrency",
                        "enabled",
                        "created_at",
                    ],
                )
            })
            .collect()
    }

    pub async fn backup_account_models(&self) -> Result<Vec<Value>> {
        let rows = sqlx::query("SELECT * FROM account_models")
            .fetch_all(&self.pool)
            .await?;
        rows.iter()
            .map(|row| {
                Self::backup_row(
                    row,
                    &[
                        "account_id",
                        "upstream_model",
                        "public_name",
                        "selected",
                        "excluded",
                        "missing",
                        "upstream_call_price",
                        "manual_call_price",
                        "media_capabilities",
                        "upstream_billing_mode",
                        "upstream_price_currency",
                        "upstream_input_price",
                        "upstream_output_price",
                        "upstream_cache_read_price",
                        "upstream_cache_write_price",
                        "upstream_call_price_tiers",
                        "upstream_video_price",
                        "upstream_video_price_tiers",
                        "manual_input_price",
                        "manual_output_price",
                        "manual_cache_read_price",
                        "manual_cache_write_price",
                        "discovered_at",
                    ],
                )
            })
            .collect()
    }

    /// 备份系统设置（§23.5）。
    ///
    /// 排除 `schema_version`：它是数据库结构版本，由启动时的迁移逻辑管理，
    /// 恢复一份旧备份不该把版本号倒回去。
    ///
    /// 也排除与本机主密钥绑定的两条（主密钥校验值、密封的 pepper）：它们在别的
    /// 机器上解不开。pepper 以明文单独进备份（`group_key_pepper`）。
    pub async fn backup_app_settings(&self) -> Result<Vec<Value>> {
        let rows = sqlx::query(
            "SELECT * FROM app_settings WHERE key NOT IN ('schema_version', 'config_revision', 'sub2api_site_gen_seq')",
        )
        .fetch_all(&self.pool)
        .await?;
        rows.iter()
            .filter(|row| {
                row.try_get::<String, _>("key").is_ok_and(|key| {
                    !crate::security::keyring::MACHINE_BOUND_SETTINGS.contains(&key.as_str())
                })
            })
            .map(|row| Self::backup_row(row, &["key", "value"]))
            .collect()
    }

    /// New API 站点级凭据。令牌是**明文**——备份信封整体已被备份口令加密，
    /// 恢复时用本机主密钥重新 seal（§23.5）。
    pub async fn backup_new_api_sites(
        &self,
        cipher: &crate::security::Cipher,
    ) -> Result<Vec<Value>> {
        let rows = sqlx::query("SELECT base_url, user_id, sealed_token FROM new_api_sites")
            .fetch_all(&self.pool)
            .await?;
        rows.iter()
            .map(|row| {
                let sealed: Vec<u8> = row.try_get("sealed_token")?;
                let token = String::from_utf8_lossy(&cipher.open(&sealed)?).into_owned();
                Ok(serde_json::json!({
                    "base_url": row.try_get::<String, _>("base_url")?,
                    "user_id": row.try_get::<String, _>("user_id")?,
                    "token": token,
                }))
            })
            .collect()
    }

    /// Sub2API 站点级登录会话凭据。令牌明文随加密备份导出，恢复时用本机主密钥重新 seal。
    pub async fn backup_sub2api_sites(
        &self,
        cipher: &crate::security::Cipher,
    ) -> Result<Vec<Value>> {
        let rows = sqlx::query(
            "SELECT base_url, sealed_refresh_token, sealed_access_token, access_expires_at, alias_urls
             FROM sub2api_sites
             ORDER BY base_url",
        )
        .fetch_all(&self.pool)
        .await?;
        rows.iter()
            .map(|row| {
                let base_url: String = row.try_get("base_url")?;
                let sealed_rt: Vec<u8> = row.try_get("sealed_refresh_token")?;
                let refresh_token = String::from_utf8_lossy(&cipher.open(&sealed_rt)?).into_owned();
                let sealed_at: Option<Vec<u8>> = row.try_get("sealed_access_token")?;
                let access_token = match sealed_at {
                    Some(bytes) if !bytes.is_empty() => {
                        Some(String::from_utf8_lossy(&cipher.open(&bytes)?).into_owned())
                    }
                    _ => None,
                };
                let alias_urls: Vec<String> = row
                    .try_get::<Option<String>, _>("alias_urls")?
                    .and_then(|raw| serde_json::from_str::<Vec<String>>(&raw).ok())
                    .map(|list| crate::storage::config::normalize_sub2api_aliases(&base_url, &list))
                    .unwrap_or_default();
                Ok(serde_json::json!({
                    "base_url": base_url,
                    "refresh_token": refresh_token,
                    "access_token": access_token,
                    "access_expires_at": row.try_get::<Option<i64>, _>("access_expires_at")?,
                    "alias_urls": alias_urls,
                }))
            })
            .collect()
    }

    /// 恢复一份配置快照：单事务内清空现有配置并整体写入（§23.5）。
    ///
    /// 引用校验在调用方完成；这里保证原子性——任何一步失败整体回滚，
    /// 现有配置分毫不动。
    pub async fn import_backup(
        &self,
        data: &crate::security::backup::BackupData,
        cipher: &crate::security::Cipher,
    ) -> Result<i64> {
        let mut tx = self.pool.begin().await?;

        // 子表先删：外键级联会带走账号的选择集、别名与凭据。
        sqlx::query("DELETE FROM dispatch_targets")
            .execute(&mut *tx)
            .await?;
        sqlx::query("DELETE FROM logical_models")
            .execute(&mut *tx)
            .await?;
        sqlx::query("DELETE FROM upstream_accounts")
            .execute(&mut *tx)
            .await?;
        sqlx::query("DELETE FROM groups").execute(&mut *tx).await?;
        // 在删除现有 sub2api_sites 之前读取代次水位，确保恢复后的站点代次严格单调递增，
        // 不会让恢复前仍在上游执行的旧刷新通过 CAS 覆盖刚恢复的凭据。
        let prev_gen_seq: i64 = sqlx::query_scalar("SELECT value FROM app_settings WHERE key = ?")
            .bind(crate::storage::config::SUB2API_SITE_GEN_SEQ_KEY)
            .fetch_optional(&mut *tx)
            .await?
            .and_then(|v: String| v.parse::<i64>().ok())
            .unwrap_or(0);
        let prev_max_gen: i64 =
            sqlx::query_scalar("SELECT COALESCE(MAX(generation), 0) FROM sub2api_sites")
                .fetch_one(&mut *tx)
                .await?;
        let pre_restore_watermark = prev_gen_seq.max(prev_max_gen);
        let mut next_site_gen = pre_restore_watermark;

        sqlx::query("DELETE FROM new_api_sites")
            .execute(&mut *tx)
            .await?;
        sqlx::query("DELETE FROM sub2api_sites")
            .execute(&mut *tx)
            .await?;

        for group in &data.groups {
            // 更早的备份没导出摘要：写一个不可能匹配、但互不相同的占位值，
            // 恢复能成功（列上有唯一约束），这些分组的 Key 需要重新生成。
            let digest = match str_field(group, "key_digest_hex") {
                digest if digest.is_empty() => format!("unset-{}", str_field(group, "id")),
                digest => digest,
            };
            sqlx::query(
                "INSERT INTO groups (id, name, key_prefix, key_digest_hex, multiplier_limit,
                    weight_multiplier, weight_reliability, weight_first_token, weight_throughput,
                    weight_cache_hit,
                    queue_capacity, max_wait_secs, allow_degrade, allow_managed_background,
                    downstream_group_id, downstream_group_name, enforce_downstream_price,
                    call_price_limit, per_call_lowest_price_first,
                    created_at)
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            )
            .bind(str_field(group, "id"))
            .bind(str_field(group, "name"))
            .bind(str_field(group, "key_prefix"))
            .bind(&digest)
            .bind(int_field(group, "multiplier_limit"))
            .bind(int_field(group, "weight_multiplier"))
            .bind(int_field(group, "weight_reliability"))
            .bind(int_field(group, "weight_first_token"))
            .bind(int_field(group, "weight_throughput"))
            // 老备份没有这一列：恢复后缓存维权重为 0，等价于升级前的四维评分。
            .bind(int_field(group, "weight_cache_hit"))
            .bind(int_field(group, "queue_capacity"))
            // 老备份没有这两列：按列默认值恢复，不要把 0 当成管理员的选择。
            .bind(int_field_or(group, "max_wait_secs", 60))
            .bind(bool_field(group, "allow_degrade"))
            .bind(bool_field(group, "allow_managed_background"))
            .bind(int_opt_field(group, "downstream_group_id"))
            .bind(str_opt_field(group, "downstream_group_name"))
            .bind(bool_field_or(group, "enforce_downstream_price", true))
            .bind(
                int_opt_field(group, "call_price_limit")
                    .filter(|&v| (0..=1_000_000 * crate::domain::fixed::SCALE).contains(&v)),
            )
            .bind(bool_field_or(group, "per_call_lowest_price_first", false))
            .bind(int_field(group, "created_at"))
            .execute(&mut *tx)
            .await?;
        }
        for account in &data.accounts {
            sqlx::query(
                "INSERT INTO upstream_accounts (id, group_id, name, base_url,
                    preferred_protocol, adaptive_protocol, media_capabilities, default_priority, calibration,
                    multiplier_mode, manual_multiplier, new_api_user_id, new_api_group,
                    limit_rpm, limit_tpm, limit_concurrency, allow_private_network, enabled,
                    is_backup, auto_sync, hide_original, created_at)
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            )
            .bind(str_field(account, "id"))
            // 未分配账号在备份里是 null / 缺字段，不能写成空串——空串会被
            // 当成一个不存在的分组 id（§4.2.3）。
            .bind(str_opt_field(account, "group_id"))
            .bind(str_field(account, "name"))
            .bind(str_field(account, "base_url"))
            .bind(str_field(account, "preferred_protocol"))
            .bind(bool_field(account, "adaptive_protocol"))
            .bind(
                str_opt_field(account, "media_capabilities")
                    .and_then(|raw| crate::domain::MediaCapabilities::parse_json(&raw).ok())
                    .map(|caps| caps.to_json_string()),
            )
            .bind(int_field(account, "default_priority"))
            .bind(int_field(account, "calibration"))
            .bind(str_field(account, "multiplier_mode"))
            .bind(int_field(account, "manual_multiplier"))
            .bind(str_opt_field(account, "new_api_user_id"))
            .bind(str_opt_field(account, "new_api_group"))
            .bind(int_opt_field(account, "limit_rpm"))
            .bind(int_opt_field(account, "limit_tpm"))
            .bind(int_opt_field(account, "limit_concurrency"))
            .bind(bool_field(account, "allow_private_network"))
            .bind(bool_field(account, "enabled"))
            .bind(bool_field(account, "is_backup"))
            .bind(bool_field(account, "auto_sync"))
            .bind(bool_field(account, "hide_original"))
            .bind(int_field(account, "created_at"))
            .execute(&mut *tx)
            .await?;
            if let Some(url) =
                str_opt_field(account, "management_url").filter(|u| !u.trim().is_empty())
            {
                sqlx::query("INSERT INTO account_management_urls (account_id, management_url) VALUES (?, ?)")
                    .bind(str_field(account, "id")).bind(url).execute(&mut *tx).await?;
            }
        }
        for secret in &data.secrets {
            // 本机主密钥重新加密：备份里的明文 Key 只在内存停留一瞬（§23.5）。
            let sealed_token = match str_opt_field(secret, "new_api_token") {
                Some(token) => Some(
                    cipher
                        .seal(token.as_bytes())
                        .context("备份恢复时重新加密令牌失败")?,
                ),
                None => None,
            };
            sqlx::query(
                "INSERT INTO upstream_secrets (account_id, new_api_token, updated_at)
                 VALUES (?, ?, ?)",
            )
            .bind(str_field(secret, "account_id"))
            .bind(&sealed_token)
            .bind(crate::storage::now_unix())
            .execute(&mut *tx)
            .await?;
        }
        // Key 池（§4.2.1）。新备份带 `account_keys`；旧备份没有这一项，由下面
        // 从 `secrets` 展开成"一把 Key 的池"，两条路径都落到同一形状。
        restore_account_keys(&mut tx, &data.account_keys, &data.secrets, cipher)
            .await
            .context("恢复账号 Key 池失败")?;
        for model in &data.logical_models {
            sqlx::query(
                "INSERT INTO logical_models (id, group_id, name, enabled, call_price_limit, created_at)
                 VALUES (?, ?, ?, ?, ?, ?)",
            )
            .bind(str_field(model, "id"))
            .bind(str_field(model, "group_id"))
            .bind(str_field(model, "name"))
            .bind(bool_field(model, "enabled"))
            .bind(
                int_opt_field(model, "call_price_limit")
                    .filter(|&v| (0..=1_000_000 * crate::domain::fixed::SCALE).contains(&v)),
            )
            .bind(int_field(model, "created_at"))
            .execute(&mut *tx)
            .await?;
        }
        for target in &data.dispatch_targets {
            sqlx::query(
                "INSERT INTO dispatch_targets (id, logical_model_id, account_id, upstream_model,
                    limit_rpm, limit_tpm, limit_concurrency, enabled, created_at)
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            )
            .bind(str_field(target, "id"))
            .bind(str_field(target, "logical_model_id"))
            .bind(str_field(target, "account_id"))
            .bind(str_field(target, "upstream_model"))
            .bind(int_opt_field(target, "limit_rpm"))
            .bind(int_opt_field(target, "limit_tpm"))
            .bind(int_opt_field(target, "limit_concurrency"))
            .bind(bool_field(target, "enabled"))
            .bind(int_field(target, "created_at"))
            .execute(&mut *tx)
            .await?;
        }
        for row in &data.account_models {
            sqlx::query(
                "INSERT INTO account_models (account_id, upstream_model, public_name,
                    selected, excluded, missing, upstream_call_price, manual_call_price,
                    media_capabilities, upstream_billing_mode, upstream_price_currency,
                    upstream_input_price, upstream_output_price, upstream_cache_read_price,
                    upstream_cache_write_price, upstream_call_price_tiers,
                    upstream_video_price, upstream_video_price_tiers,
                    manual_input_price, manual_output_price, manual_cache_read_price,
                    manual_cache_write_price, discovered_at)
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            )
            .bind(str_field(row, "account_id"))
            .bind(str_field(row, "upstream_model"))
            .bind(str_field(row, "public_name"))
            .bind(bool_field(row, "selected"))
            .bind(bool_field(row, "excluded"))
            .bind(bool_field(row, "missing"))
            .bind(
                int_opt_field(row, "upstream_call_price")
                    .filter(|&v| (0..=1_000_000 * crate::domain::fixed::SCALE).contains(&v)),
            )
            .bind(
                int_opt_field(row, "manual_call_price")
                    .filter(|&v| (0..=1_000_000 * crate::domain::fixed::SCALE).contains(&v)),
            )
            .bind(
                str_opt_field(row, "media_capabilities")
                    .and_then(|raw| crate::domain::MediaCapabilities::parse_json(&raw).ok())
                    .map(|caps| caps.to_json_string()),
            )
            .bind(str_opt_field(row, "upstream_billing_mode"))
            .bind(str_opt_field(row, "upstream_price_currency"))
            .bind(int_opt_field(row, "upstream_input_price").filter(|&v| v >= 0))
            .bind(int_opt_field(row, "upstream_output_price").filter(|&v| v >= 0))
            .bind(int_opt_field(row, "upstream_cache_read_price").filter(|&v| v >= 0))
            .bind(int_opt_field(row, "upstream_cache_write_price").filter(|&v| v >= 0))
            .bind(crate::multiplier::probe::serialize_price_tiers(
                &crate::multiplier::probe::parse_price_tiers_json(
                    str_opt_field(row, "upstream_call_price_tiers").as_deref(),
                ),
            ))
            .bind(
                int_opt_field(row, "upstream_video_price")
                    .filter(|&v| (0..=1_000_000 * crate::domain::fixed::SCALE).contains(&v)),
            )
            .bind(crate::multiplier::probe::serialize_price_tiers(
                &crate::multiplier::probe::parse_price_tiers_json(
                    str_opt_field(row, "upstream_video_price_tiers").as_deref(),
                ),
            ))
            .bind(
                int_opt_field(row, "manual_input_price")
                    .filter(|&v| (0..=1_000_000 * crate::domain::fixed::SCALE).contains(&v)),
            )
            .bind(
                int_opt_field(row, "manual_output_price")
                    .filter(|&v| (0..=1_000_000 * crate::domain::fixed::SCALE).contains(&v)),
            )
            .bind(
                int_opt_field(row, "manual_cache_read_price")
                    .filter(|&v| (0..=1_000_000 * crate::domain::fixed::SCALE).contains(&v)),
            )
            .bind(
                int_opt_field(row, "manual_cache_write_price")
                    .filter(|&v| (0..=1_000_000 * crate::domain::fixed::SCALE).contains(&v)),
            )
            .bind(int_field(row, "discovered_at"))
            .execute(&mut *tx)
            .await?;
        }
        // 系统设置：整体替换而不是合并，否则旧备份恢复后会留下一半新一半旧的
        // 设置项。`schema_version` 不动——它由启动时的迁移逻辑管理（§23.5）。
        let pre_restore_downstream: Option<String> =
            sqlx::query_scalar("SELECT value FROM app_settings WHERE key = ?")
                .bind(crate::downstream::SETTINGS_KEY)
                .fetch_optional(&mut *tx)
                .await?;
        let old_downstream_origin = pre_restore_downstream
            .as_deref()
            .and_then(crate::downstream::parse_config_origin);
        let mut restored_downstream_value: Option<String> = None;

        for row in &data.app_settings {
            let key = str_field(row, "key");
            // 配置修订号也不恢复：它只能前进，倒回去会让别的标签页的旧版本号
            // 重新"有效"（§7.4）。机器绑定的设置项同样不跨机器恢复。
            if key.is_empty()
                || key == "schema_version"
                || key == "config_revision"
                || key == crate::storage::config::SUB2API_SITE_GEN_SEQ_KEY
                || crate::security::keyring::MACHINE_BOUND_SETTINGS.contains(&key.as_str())
            {
                continue;
            }
            let value = str_field(row, "value");
            if key == crate::downstream::SETTINGS_KEY {
                restored_downstream_value = Some(value.clone());
            }
            sqlx::query(
                "INSERT INTO app_settings (key, value, updated_at) VALUES (?, ?, ?)
                 ON CONFLICT(key) DO UPDATE SET value = excluded.value,
                                                updated_at = excluded.updated_at",
            )
            .bind(&key)
            .bind(value)
            .bind(crate::storage::now_unix())
            .execute(&mut *tx)
            .await?;
        }
        // 备份不含下游管理员令牌；若恢复后的下游地址与本机原地址不同，清除本机旧令牌，
        // 绝不把旧 Sub2API 实例的管理员令牌发给恢复出来的另一个地址。
        if let Some(restored_raw) = restored_downstream_value {
            let new_origin = crate::downstream::parse_config_origin(&restored_raw);
            if new_origin != old_downstream_origin {
                sqlx::query(
                    "INSERT INTO app_settings (key, value, updated_at) VALUES (?, '', ?)
                     ON CONFLICT(key) DO UPDATE SET value = excluded.value,
                                                    updated_at = excluded.updated_at",
                )
                .bind(crate::downstream::TOKEN_KEY)
                .bind(crate::storage::now_unix())
                .execute(&mut *tx)
                .await?;
            }
        }

        for site in &data.new_api_sites {
            let sealed = cipher
                .seal(str_field(site, "token").as_bytes())
                .context("备份恢复时重新加密站点令牌失败")?;
            sqlx::query(
                "INSERT INTO new_api_sites (base_url, user_id, sealed_token, updated_at)
                 VALUES (?, ?, ?, ?)",
            )
            .bind(str_field(site, "base_url"))
            .bind(str_field(site, "user_id"))
            .bind(&sealed)
            .bind(crate::storage::now_unix())
            .execute(&mut *tx)
            .await?;
        }
        for site in &data.sub2api_sites {
            // 备份保存的是已规范化的站点键，此处绝不再二次剥离 `/v1` 或 `/v1beta`。
            let base_url =
                crate::storage::config::canonical_sub2api_site_key(&str_field(site, "base_url"));
            let refresh_raw = str_field(site, "refresh_token");
            let refresh_token = refresh_raw.trim();
            if base_url.is_empty() || refresh_token.is_empty() {
                continue;
            }
            let sealed_rt = cipher
                .seal(refresh_token.as_bytes())
                .context("备份恢复时重新加密 Sub2API 站点刷新令牌失败")?;
            let sealed_at = site
                .get("access_token")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(|token| {
                    cipher
                        .seal(token.as_bytes())
                        .context("备份恢复时重新加密 Sub2API 站点访问令牌失败")
                })
                .transpose()?;
            let access_expires_at = site.get("access_expires_at").and_then(Value::as_i64);
            let alias_urls_raw: Vec<String> = site
                .get("alias_urls")
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .filter_map(Value::as_str)
                        .map(str::to_string)
                        .collect()
                })
                .unwrap_or_default();
            let normalized_aliases =
                crate::storage::config::normalize_sub2api_aliases(&base_url, &alias_urls_raw);
            let encoded_aliases = if normalized_aliases.is_empty() {
                None
            } else {
                serde_json::to_string(&normalized_aliases).ok()
            };
            next_site_gen = next_site_gen.saturating_add(1);
            sqlx::query(
                "INSERT INTO sub2api_sites (
                    base_url, sealed_refresh_token, sealed_access_token, access_expires_at,
                    generation, last_refreshed_at, last_error, alias_urls, updated_at
                 )
                 VALUES (?, ?, ?, ?, ?, NULL, NULL, ?, ?)",
            )
            .bind(&base_url)
            .bind(&sealed_rt)
            .bind(sealed_at.as_deref())
            .bind(access_expires_at)
            .bind(next_site_gen)
            .bind(encoded_aliases)
            .bind(crate::storage::now_unix())
            .execute(&mut *tx)
            .await?;
        }
        if next_site_gen > prev_gen_seq {
            sqlx::query(
                "INSERT INTO app_settings (key, value, updated_at) VALUES (?, ?, ?)
                 ON CONFLICT(key) DO UPDATE SET value = excluded.value,
                                                updated_at = excluded.updated_at",
            )
            .bind(crate::storage::config::SUB2API_SITE_GEN_SEQ_KEY)
            .bind(next_site_gen.to_string())
            .bind(crate::storage::now_unix())
            .execute(&mut *tx)
            .await?;
        }
        // pepper 跟着备份走：备份里的分组摘要是用它算的。旧备份没有它时保留
        // 本机现有 pepper（那种备份本来也不带摘要）。
        if let Some(pepper) = data.group_key_pepper()? {
            sqlx::query(
                "INSERT INTO app_settings (key, value, updated_at) VALUES (?, ?, ?)
                 ON CONFLICT(key) DO UPDATE SET value = excluded.value,
                                                updated_at = excluded.updated_at",
            )
            .bind(crate::security::keyring::PEPPER_KEY)
            .bind(crate::security::keyring::seal_pepper(cipher, &pepper)?)
            .bind(crate::storage::now_unix())
            .execute(&mut *tx)
            .await?;
        }

        tx.commit().await?;
        Ok(pre_restore_watermark)
    }

    // ------------------------------------------------------------ 校准记录

    /// 一个账号最近的对账记录，新的在前。
    pub async fn list_calibration_records(
        &self,
        account_id: &str,
        limit: i64,
    ) -> Result<Vec<CalibrationRecord>> {
        let rows = sqlx::query(
            "SELECT * FROM calibration_records WHERE account_id = ?
             ORDER BY created_at DESC LIMIT ?",
        )
        .bind(account_id)
        .bind(limit.clamp(1, 100))
        .fetch_all(&self.pool)
        .await?;
        rows.iter()
            .map(|row| {
                Ok(CalibrationRecord {
                    id: row.try_get("id")?,
                    account_id: row.try_get("account_id")?,
                    logical_model: row.try_get("logical_model")?,
                    period_start: row.try_get("period_start")?,
                    period_end: row.try_get("period_end")?,
                    gateway_requests: row.try_get("gateway_requests")?,
                    reported: row.try_get("reported")?,
                    calibration: row.try_get("calibration")?,
                    created_at: row.try_get("created_at")?,
                })
            })
            .collect()
    }

    // ------------------------------------------------ 动态状态与快照持久化

    /// 覆盖写入一个账号的倍率状态（§11.4）。
    pub async fn upsert_multiplier_snapshot(&self, snapshot: &MultiplierSnapshotRow) -> Result<()> {
        let mut tx = self.begin_config().await?;
        tx.upsert_multiplier_snapshot(snapshot).await?;
        tx.commit().await
    }

    pub async fn list_multiplier_snapshots(&self) -> Result<Vec<MultiplierSnapshotRow>> {
        let rows = sqlx::query("SELECT * FROM multiplier_snapshots")
            .fetch_all(&self.pool)
            .await?;
        rows.iter()
            .map(|row| {
                let source: String = row.try_get("source")?;
                Ok(MultiplierSnapshotRow {
                    account_id: row.try_get("account_id")?,
                    multiplier: Multiplier::from_raw(row.try_get("multiplier")?),
                    source: MultiplierMode::parse(&source)
                        .with_context(|| format!("数据库中的倍率来源无法识别：{source}"))?,
                    status: row.try_get("status")?,
                    observed_at: row.try_get("observed_at")?,
                    refreshed_at: row.try_get("refreshed_at")?,
                    stale_since: row.try_get("stale_since")?,
                    last_error: row.try_get("last_error")?,
                })
            })
            .collect()
    }

    /// 批量覆盖粘性绑定。由 60 秒快照任务调用，不在热路径上（§19.4）。
    pub async fn save_sticky_bindings(&self, rows: &[StickyBindingRow]) -> Result<()> {
        if rows.is_empty() {
            return Ok(());
        }
        let mut tx = self.pool.begin().await?;
        for row in rows {
            sqlx::query(
                "INSERT OR REPLACE INTO sticky_bindings (sticky_key, group_id, logical_model,
                    target_id, credential_digest, bound_at, last_used_at, migrated_at,
                    context_bytes)
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            )
            .bind(&row.sticky_key)
            .bind(&row.group_id)
            .bind(&row.logical_model)
            .bind(&row.target_id)
            .bind(&row.credential_digest)
            .bind(row.bound_at)
            .bind(row.last_used_at)
            .bind(row.migrated_at)
            .bind(row.context_bytes)
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    /// 列出至少有一个模型带有上游按次或结构化报价的账号 ID 集合。
    pub async fn account_ids_with_upstream_prices(
        &self,
    ) -> Result<std::collections::HashSet<String>> {
        let rows = sqlx::query(
            "SELECT DISTINCT account_id FROM account_models
              WHERE upstream_call_price IS NOT NULL
                 OR upstream_billing_mode IS NOT NULL",
        )
        .fetch_all(&self.pool)
        .await?;
        let mut out = std::collections::HashSet::with_capacity(rows.len());
        for row in rows {
            out.insert(row.try_get::<String, _>("account_id")?);
        }
        Ok(out)
    }

    /// 列出模型目录中至少包含一条记录的账号 ID 集合（供后台自动同步上游价格）。
    pub async fn account_ids_with_models(&self) -> Result<std::collections::HashSet<String>> {
        let rows = sqlx::query("SELECT DISTINCT account_id FROM account_models")
            .fetch_all(&self.pool)
            .await?;
        let mut out = std::collections::HashSet::with_capacity(rows.len());
        for row in rows {
            out.insert(row.try_get::<String, _>("account_id")?);
        }
        Ok(out)
    }

    /// 读取尚未过期的粘性绑定。
    pub async fn load_sticky_bindings(&self, not_before: i64) -> Result<Vec<StickyBindingRow>> {
        let rows = sqlx::query("SELECT * FROM sticky_bindings WHERE last_used_at >= ?")
            .bind(not_before)
            .fetch_all(&self.pool)
            .await?;
        rows.iter()
            .map(|row| {
                Ok(StickyBindingRow {
                    sticky_key: row.try_get("sticky_key")?,
                    group_id: row.try_get("group_id")?,
                    logical_model: row.try_get("logical_model")?,
                    target_id: row.try_get("target_id")?,
                    credential_digest: row.try_get("credential_digest")?,
                    bound_at: row.try_get("bound_at")?,
                    last_used_at: row.try_get("last_used_at")?,
                    migrated_at: row.try_get("migrated_at")?,
                    context_bytes: row.try_get("context_bytes")?,
                })
            })
            .collect()
    }

    /// 删除已过期或指向已消失目标的绑定。
    pub async fn prune_sticky_bindings(&self, older_than: i64) -> Result<u64> {
        let affected = sqlx::query(
            "DELETE FROM sticky_bindings
              WHERE last_used_at < ?
                 OR target_id NOT IN (SELECT id FROM dispatch_targets)",
        )
        .bind(older_than)
        .execute(&self.pool)
        .await?
        .rows_affected();
        Ok(affected)
    }

    /// 清除单个目标的持久化粘性绑定，避免重启后恢复已手动清除的绑定。
    pub async fn delete_sticky_bindings_for_target(&self, target_id: &str) -> Result<u64> {
        let affected = sqlx::query("DELETE FROM sticky_bindings WHERE target_id = ?")
            .bind(target_id)
            .execute(&self.pool)
            .await?
            .rows_affected();
        Ok(affected)
    }

    /// 清除一组目标的持久化粘性绑定（如按账号清空）。
    pub async fn delete_sticky_bindings_for_targets(&self, target_ids: &[String]) -> Result<u64> {
        if target_ids.is_empty() {
            return Ok(0);
        }
        let mut builder = sqlx::QueryBuilder::<sqlx::Sqlite>::new(
            "DELETE FROM sticky_bindings WHERE target_id IN (",
        );
        let mut separated = builder.separated(", ");
        for id in target_ids {
            separated.push_bind(id);
        }
        separated.push_unseparated(")");
        let affected = builder
            .build()
            .persistent(false)
            .execute(&self.pool)
            .await?
            .rows_affected();
        Ok(affected)
    }

    /// 清空全部持久化粘性绑定。
    pub async fn delete_sticky_bindings_all(&self) -> Result<u64> {
        let affected = sqlx::query("DELETE FROM sticky_bindings")
            .execute(&self.pool)
            .await?
            .rows_affected();
        Ok(affected)
    }

    /// 归还空闲页（§22）。只在库处于 `auto_vacuum = INCREMENTAL` 时生效：
    /// 新建的库在打开时就设成这个模式；更早建的库是 NONE，切换必须做一次全量
    /// VACUUM（锁全库、临时占用双倍空间），这里不替运维做这个决定，直接跳过。
    pub async fn incremental_vacuum(&self, pages: i64) -> Result<bool> {
        let mode: i64 = sqlx::query_scalar("PRAGMA auto_vacuum")
            .fetch_one(&self.pool)
            .await?;
        if mode != 2 {
            return Ok(false);
        }
        // PRAGMA 不接受绑定参数；页数是本进程的常量，不含外部输入。
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "PRAGMA incremental_vacuum({pages})"
        )))
        .execute(&self.pool)
        .await?;
        Ok(true)
    }

    /// 清理超过保留期的管理员审计日志，防止 `admin_audit_log` 无限增长。
    pub async fn prune_audit_log(&self, older_than: i64, batch: i64) -> Result<u64> {
        let affected = sqlx::query(
            "DELETE FROM admin_audit_log
              WHERE rowid IN (
                  SELECT rowid FROM admin_audit_log WHERE occurred_at < ? LIMIT ?
              )",
        )
        .bind(older_than)
        .bind(batch)
        .execute(&self.pool)
        .await?
        .rows_affected();
        Ok(affected)
    }

    /// 非阻塞 WAL checkpoint：把已完成页刷回主库，不影响并发读者。
    pub async fn wal_checkpoint_passive(&self) -> Result<(i64, i64, i64)> {
        let row = sqlx::query("PRAGMA wal_checkpoint(PASSIVE)")
            .fetch_one(&self.pool)
            .await?;
        Ok((row.try_get(0)?, row.try_get(1)?, row.try_get(2)?))
    }

    /// 执行 `PRAGMA optimize`，让 SQLite 定期刷新查询规划器统计。
    pub async fn optimize(&self) -> Result<()> {
        sqlx::query("PRAGMA optimize").execute(&self.pool).await?;
        Ok(())
    }

    /// 采集数据库文件大小、WAL/空闲页与核心表行数，供设置页「存储与维护」面板展示。
    pub async fn storage_stats(&self, data_dir: &std::path::Path) -> Result<StorageStats> {
        let file_len = |name: &str| {
            std::fs::metadata(data_dir.join(name))
                .map(|m| m.len())
                .unwrap_or(0)
        };
        let db_bytes = file_len("akhub.sqlite");
        let wal_bytes = file_len("akhub.sqlite-wal");
        let shm_bytes = file_len("akhub.sqlite-shm");

        let page_size: i64 = sqlx::query_scalar("PRAGMA page_size")
            .fetch_one(&self.reader)
            .await?;
        let page_count: i64 = sqlx::query_scalar("PRAGMA page_count")
            .fetch_one(&self.reader)
            .await?;
        let freelist_pages: i64 = sqlx::query_scalar("PRAGMA freelist_count")
            .fetch_one(&self.reader)
            .await?;
        let auto_vacuum_raw: i64 = sqlx::query_scalar("PRAGMA auto_vacuum")
            .fetch_one(&self.reader)
            .await?;
        let journal_mode: String = sqlx::query_scalar("PRAGMA journal_mode")
            .fetch_one(&self.reader)
            .await?;
        let request_records_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM request_records")
            .fetch_one(&self.reader)
            .await?;
        let request_attempts_count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM request_attempts")
                .fetch_one(&self.reader)
                .await?;
        let response_states_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM response_states")
            .fetch_one(&self.reader)
            .await?;
        let audit_log_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM admin_audit_log")
            .fetch_one(&self.reader)
            .await?;

        let auto_vacuum_mode = match auto_vacuum_raw {
            1 => "full",
            2 => "incremental",
            _ => "none",
        }
        .to_string();

        Ok(StorageStats {
            db_bytes,
            wal_bytes,
            shm_bytes,
            page_size,
            page_count,
            freelist_pages,
            freelist_bytes: (freelist_pages.max(0) as u64).saturating_mul(page_size.max(0) as u64),
            auto_vacuum_mode,
            journal_mode,
            request_records_count,
            request_attempts_count,
            response_states_count,
            audit_log_count,
        })
    }

    /// 执行管理员触发的数据库维护动作。
    pub async fn run_maintenance(&self, action: MaintenanceAction) -> Result<MaintenanceResult> {
        match action {
            MaintenanceAction::Checkpoint => {
                let row = sqlx::query("PRAGMA wal_checkpoint(TRUNCATE)")
                    .fetch_one(&self.pool)
                    .await?;
                let busy: i64 = row.try_get(0)?;
                let log_pages: i64 = row.try_get(1)?;
                let checkpointed_pages: i64 = row.try_get(2)?;
                Ok(MaintenanceResult {
                    action: "checkpoint",
                    detail: format!(
                        "WAL 检查点完成（日志 {log_pages} 页，已回写 {checkpointed_pages} 页，busy={busy}）"
                    ),
                })
            }
            MaintenanceAction::IncrementalVacuum => {
                let reclaimed = self.incremental_vacuum(8_000).await?;
                let detail = if reclaimed {
                    "已执行增量空闲页回收（最多 8,000 页）".to_string()
                } else {
                    "当前数据库 auto_vacuum=NONE（历史旧库），增量回收未生效；如需彻底缩容请在低峰期离线执行一次 sqlite3 VACUUM".to_string()
                };
                Ok(MaintenanceResult {
                    action: "incremental_vacuum",
                    detail,
                })
            }
            MaintenanceAction::Optimize => {
                self.optimize().await?;
                Ok(MaintenanceResult {
                    action: "optimize",
                    detail: "已刷新 SQLite 统计信息（PRAGMA optimize）".to_string(),
                })
            }
        }
    }

    /// 批量覆盖性能 EWMA 快照。
    pub async fn save_perf_snapshots(&self, rows: &[PerfSnapshotRow]) -> Result<()> {
        if rows.is_empty() {
            return Ok(());
        }
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        for row in rows {
            sqlx::query(
                "INSERT OR REPLACE INTO target_perf_snapshot (target_id, protocol, streaming,
                    samples, weight, perf_weight, success_rate, first_token_ms,
                    first_token_dev_ms, total_ms, total_dev_ms, output_tps, cache_hit,
                    cache_samples, last_sample_at, last_success_at, rated_weight,
                    last_rated_at, updated_at)
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            )
            .bind(&row.target_id)
            .bind(row.protocol.as_str())
            .bind(row.streaming)
            .bind(row.samples)
            .bind(row.weight)
            .bind(row.perf_weight)
            .bind(row.success_rate)
            .bind(row.first_token_ms)
            .bind(row.first_token_dev_ms)
            .bind(row.total_ms)
            .bind(row.total_dev_ms)
            .bind(row.output_tps)
            .bind(row.cache_hit)
            .bind(row.cache_samples)
            .bind(row.last_sample_at)
            .bind(row.last_success_at)
            .bind(row.rated_weight)
            .bind(row.last_rated_at)
            .bind(row.updated_at)
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    /// 读取仍然新鲜的性能快照。超过 24 小时的快照由调用方通过 `not_before` 丢弃。
    pub async fn load_perf_snapshots(&self, not_before: i64) -> Result<Vec<PerfSnapshotRow>> {
        let rows = sqlx::query(
            "SELECT * FROM target_perf_snapshot
              WHERE updated_at >= ?
                AND target_id IN (SELECT id FROM dispatch_targets)",
        )
        .bind(not_before)
        .fetch_all(&self.pool)
        .await?;
        rows.iter()
            .map(|row| {
                let protocol: String = row.try_get("protocol")?;
                Ok(PerfSnapshotRow {
                    target_id: row.try_get("target_id")?,
                    protocol: Protocol::parse(&protocol)
                        .with_context(|| format!("数据库中的协议无法识别：{protocol}"))?,
                    streaming: row.try_get("streaming")?,
                    samples: row.try_get("samples")?,
                    weight: row.try_get("weight")?,
                    perf_weight: row.try_get("perf_weight")?,
                    success_rate: row.try_get("success_rate")?,
                    first_token_ms: row.try_get("first_token_ms")?,
                    first_token_dev_ms: row.try_get("first_token_dev_ms")?,
                    total_ms: row.try_get("total_ms")?,
                    total_dev_ms: row.try_get("total_dev_ms")?,
                    output_tps: row.try_get("output_tps")?,
                    cache_hit: row.try_get("cache_hit")?,
                    cache_samples: row.try_get("cache_samples")?,
                    last_sample_at: row.try_get("last_sample_at")?,
                    last_success_at: row.try_get("last_success_at")?,
                    rated_weight: row.try_get("rated_weight")?,
                    last_rated_at: row.try_get("last_rated_at")?,
                    updated_at: row.try_get("updated_at")?,
                })
            })
            .collect()
    }

    /// 丢弃过期或指向已消失目标的性能快照。
    pub async fn prune_perf_snapshots(&self, older_than: i64) -> Result<u64> {
        let affected = sqlx::query(
            "DELETE FROM target_perf_snapshot
              WHERE updated_at < ?
                 OR target_id NOT IN (SELECT id FROM dispatch_targets)",
        )
        .bind(older_than)
        .execute(&self.pool)
        .await?
        .rows_affected();
        Ok(affected)
    }

    /// 删除单个目标的全部持久化性能快照，配合管理台重置性能历史操作，防止重启后复活旧劣化样本。
    pub async fn delete_perf_snapshots_for_target(&self, target_id: &str) -> Result<u64> {
        let affected = sqlx::query("DELETE FROM target_perf_snapshot WHERE target_id = ?")
            .bind(target_id)
            .execute(&self.pool)
            .await?
            .rows_affected();
        Ok(affected)
    }

    /// 记录一条管理操作审计。
    pub async fn record_audit(
        &self,
        actor: &str,
        action: &str,
        object: &str,
        result: &str,
    ) -> Result<()> {
        sqlx::query(
            "INSERT INTO admin_audit_log (id, occurred_at, actor, action, object, result)
             VALUES (?, ?, ?, ?, ?, ?)",
        )
        .bind(new_id("aud"))
        .bind(now_unix())
        .bind(actor)
        .bind(action)
        .bind(object)
        .bind(result)
        .execute(&self.pool)
        .await?;
        Ok(())
    }
}

/// 一条不含正文的请求元数据（§24.1）。
#[derive(Debug, Clone)]
pub struct RequestRecord {
    pub request_id: String,
    pub started_at: i64,
    pub duration_ms: i64,
    pub protocol: Protocol,
    pub streaming: bool,
    pub group_id: Option<String>,
    pub logical_model: Option<String>,
    pub target_id: Option<String>,
    pub account_id: Option<String>,
    pub upstream_model: Option<String>,
    pub request_bytes: i64,
    pub upstream_status: Option<i64>,
    pub http_status: i64,
    pub error_code: Option<String>,
    /// 实际使用的上游端点，跨协议时与下游入口不同（§14.3）。
    pub endpoint: Option<String>,
    /// 为完成本次请求丢弃的白名单能力，逗号分隔；无降级时为空（§14.8）。
    pub degraded: Option<String>,
    /// 本次实际使用的有效倍率，以及同一逻辑模型内当时的倍率区间（§11.6）。
    pub effective_multiplier: Option<Multiplier>,
    pub cheapest_multiplier: Option<Multiplier>,
    pub dearest_multiplier: Option<Multiplier>,
    /// 按次计费模型本次实际使用的有效按次价，以及当时同一逻辑模型内按次价格区间。
    pub effective_call_price: Option<Multiplier>,
    pub cheapest_call_price: Option<Multiplier>,
    pub dearest_call_price: Option<Multiplier>,
    pub attempts: i64,
    pub queued_ms: i64,
    pub sticky_hit: bool,
    /// 绑定里的目标有没有**真的被用上**（§24.1）。
    ///
    /// `sticky_hit` 只说明"找到了一条绑定"：软亲和路径下它在重新抽签之前就置位，
    /// 于是系统性高估粘性——现场（AwsClaude / opus-5-5）`sticky_hit` 看着 82.8%，
    /// 实测相邻请求仍有 35% 换了账号。两者合起来才回答得了"到底粘住了没有"：
    /// `hit=true, kept=false` 就是"有绑定、但被抽签抽走了"。
    pub sticky_kept: Option<bool>,
    /// 首个语义块到达的时间（流式才有），毫秒（§6.6）。
    pub first_token_ms: Option<i64>,
    /// 本次请求的输入/输出 Token；上游没上报时为空，绝不估算（§6.8）。
    pub input_tokens: Option<i64>,
    pub output_tokens: Option<i64>,
    /// 产生这条记录时的配置快照版本（§6.6）。
    pub config_version: Option<i64>,
    /// 为保住前缀缓存而等待的时长（§6.6、§24.1）。与 `queued_ms` 分开，
    /// 因为"等一个忙但健康的粘性目标"和"等一个空闲槽位"是两种成本。
    pub sticky_wait_ms: Option<i64>,
    /// 这次粘性等待用到的缓存新鲜度系数（§10.3 的三档）。
    pub sticky_freshness: Option<f64>,
    /// 这次命中的粘性键来自哪一级（§24.1）。
    pub sticky_origin: Option<String>,
    /// 输出速度（token/秒），流式与非流式都算得出（§24.1）。
    pub output_tps: Option<f64>,
    /// 缓存读/写与思考 Token（§11.6）。上游没上报就是 None，绝不估算。
    pub cache_read_tokens: Option<i64>,
    pub cache_write_tokens: Option<i64>,
    pub reasoning_tokens: Option<i64>,
    /// 本次有效倍率的来源：`auto` / `manual`（§24.1）。
    pub multiplier_source: Option<String>,
    /// 本次的额度状态快照（§24.1）。
    pub quota_status: Option<String>,
    /// 候选过滤原因摘要（§24.1）；格式为 `原因×个数` 的逗号分隔串。
    pub filter_summary: Option<String>,
    /// 候选过滤原因的**具体**说明（§24.1）：哪个账号、哪项能力、哪个端点。
    pub filter_details: Option<String>,
    /// 最终选中的层（优先级数字）；粘性命中时是绑定目标所在的层（§24.1）。
    pub selected_layer: Option<i64>,
    /// 这次请求最终落在哪把 Key 上（§4.2.1、§3.3）。
    ///
    /// 存**行 ID**（不是凭据摘要）：这是给人看的诊断字段，用来回答"这次走的
    /// 哪把 Key"。凭据本身绝不落库，标签是管理员自己填的（§23.4、§24.1）。
    ///
    /// 多 Key 账号里"同一个目标、不同 Key"的性能与缓存表现完全不同——上游的
    /// 前缀缓存按凭据隔离，而 Key 是随机抽的。没有这一列就无从判断一次缓存
    /// 未命中到底是因为换了账号还是换了 Key。
    pub key_id: Option<String>,
    pub key_label: Option<String>,
    /// 因为「上游不接受这个思考档位」而在同一个目标上重发了几次（§14.6）。
    ///
    /// `attempts` 数的是目标个数，数不到同一目标内的重发。2026-10-15 现场一次
    /// 请求打了 4 次上游，记录里却是 `attempts=1`——重发白烧的延迟必须自己可见。
    pub effort_retries: i64,
    /// 每次上游尝试的明细（§6.6）。写入时与主记录同一事务。
    pub attempts_detail: Vec<AttemptRecord>,
}

/// 一次上游尝试的明细（§6.6）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttemptRecord {
    pub seq: i64,
    pub target_id: Option<String>,
    pub account_id: Option<String>,
    pub upstream_model: Option<String>,
    pub endpoint: Option<String>,
    pub started_at: i64,
    pub duration_ms: i64,
    /// `ok` / `failed` / `missing_endpoint` / `opaque_rejection` /
    /// `content_filtered` / `effort_exhausted` / `effort_retry`。
    pub outcome: String,
    pub error_code: Option<String>,
    /// 这一次尝试真正从上游拿到的状态码；网关自己判定的失败是 `None`。
    pub upstream_status: Option<i64>,
    /// 这一次尝试实际发出去的思考档位；`None` 是"不指定档位"（§14.6）。
    pub effort: Option<String>,
    /// 这次失败是否计入尝试预算：廉价的连接失败不计（§13.1）。
    pub counts_against_budget: bool,
    /// 这一次尝试用的是哪把 Key（§4.2.1）。
    ///
    /// 换 Key 重试时同一条请求会留下多条不同 Key 的明细——"换了三把 Key 才通"
    /// 在请求记录里因此一目了然（§7.3）。
    pub key_id: Option<String>,
    pub key_label: Option<String>,
}

/// 一条网关托管的后台任务（计划 §29.1）。
#[derive(Debug, Clone)]
pub struct BackgroundTaskRow {
    pub id: String,
    pub group_id: String,
    pub logical_model: String,
    pub account_id: Option<String>,
    pub target_id: Option<String>,
    /// queued / running / completed / incomplete / failed / cancelled / interrupted
    pub status: String,
    pub upstream_id: Option<String>,
    pub created_at: i64,
    pub heartbeat_at: i64,
    pub finished_at: Option<i64>,
    pub error_code: Option<String>,
    pub sealed_output: Option<Vec<u8>>,
    pub expires_at: i64,
}

fn background_task_row(row: &sqlx::sqlite::SqliteRow) -> Result<BackgroundTaskRow> {
    Ok(BackgroundTaskRow {
        id: row.try_get("id")?,
        group_id: row.try_get("group_id")?,
        logical_model: row.try_get("logical_model")?,
        account_id: row.try_get("account_id")?,
        target_id: row.try_get("target_id")?,
        status: row.try_get("status")?,
        upstream_id: row.try_get("upstream_id")?,
        created_at: row.try_get("created_at")?,
        heartbeat_at: row.try_get("heartbeat_at")?,
        finished_at: row.try_get("finished_at")?,
        error_code: row.try_get("error_code")?,
        sealed_output: row.try_get("sealed_output")?,
        expires_at: row.try_get("expires_at")?,
    })
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RequestSort {
    #[default]
    StartedAt,
    DurationMs,
    HttpStatus,
}

#[derive(Debug, Clone, Copy, Default, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SortDirection {
    Asc,
    #[default]
    Desc,
}

/// 请求记录筛选条件（§6.6）。全部字段可选，空表示不限。
#[derive(Debug, Clone, Default)]
pub struct RequestFilter {
    pub since: Option<i64>,
    pub until: Option<i64>,
    pub request_id: Option<String>,
    pub group_id: Option<String>,
    pub logical_model: Option<String>,
    pub upstream_model: Option<String>,
    pub http_status: Option<u16>,
    pub sort_by: RequestSort,
    pub sort_dir: SortDirection,
    pub target_id: Option<String>,
    pub account_id: Option<String>,
    /// `ok` 只保留 2xx；`error` 只保留非 2xx 或带错误码的记录。
    pub status: Option<String>,
    pub error_code: Option<String>,
}

/// 把筛选条件拼进 QueryBuilder；值全部走 bind，SQL 片段是常量。
fn push_request_filter(builder: &mut sqlx::QueryBuilder<sqlx::Sqlite>, filter: &RequestFilter) {
    let mut first = true;
    fn clause(builder: &mut sqlx::QueryBuilder<sqlx::Sqlite>, first: &mut bool, text: &str) {
        if *first {
            builder.push(" WHERE ");
            *first = false;
        } else {
            builder.push(" AND ");
        }
        builder.push(text);
    }
    if let Some(since) = filter.since {
        clause(builder, &mut first, "started_at >= ");
        builder.push_bind(since);
    }
    if let Some(until) = filter.until {
        clause(builder, &mut first, "started_at <= ");
        builder.push_bind(until);
    }
    if let Some(value) = filter.request_id.as_deref() {
        clause(builder, &mut first, "request_id = ");
        builder.push_bind(value);
    }
    if let Some(value) = filter.group_id.as_deref() {
        clause(builder, &mut first, "group_id = ");
        builder.push_bind(value);
    }
    if let Some(value) = filter.logical_model.as_deref() {
        clause(builder, &mut first, "logical_model = ");
        builder.push_bind(value);
    }
    if let Some(value) = filter.upstream_model.as_deref() {
        clause(builder, &mut first, "upstream_model = ");
        builder.push_bind(value);
    }
    if let Some(value) = filter.http_status {
        clause(builder, &mut first, "http_status = ");
        builder.push_bind(i64::from(value));
    }
    if let Some(value) = filter.target_id.as_deref() {
        clause(builder, &mut first, "target_id = ");
        builder.push_bind(value);
    }
    if let Some(value) = filter.account_id.as_deref() {
        clause(builder, &mut first, "account_id = ");
        builder.push_bind(value);
    }
    if let Some(value) = filter.error_code.as_deref() {
        clause(builder, &mut first, "error_code = ");
        builder.push_bind(value);
    }
    match filter.status.as_deref() {
        Some("ok") => clause(
            builder,
            &mut first,
            "(http_status >= 200 AND http_status < 300 AND error_code IS NULL)",
        ),
        Some("failed") => clause(
            builder,
            &mut first,
            "(http_status < 200 OR http_status >= 300 OR error_code IS NOT NULL) AND error_code IS NOT 'client_gone'",
        ),
        Some("recovered") => clause(
            builder,
            &mut first,
            "(http_status >= 200 AND http_status < 300 AND error_code IS NULL AND attempts > 1)",
        ),
        Some("error") => clause(
            builder,
            &mut first,
            "(http_status < 200 OR http_status >= 300 OR error_code IS NOT NULL)",
        ),
        _ => {}
    }
}

/// 数据库健康与空间占用快照，供管理台「存储与维护」展示。
#[derive(Debug, Clone, serde::Serialize)]
pub struct StorageStats {
    pub db_bytes: u64,
    pub wal_bytes: u64,
    pub shm_bytes: u64,
    pub page_size: i64,
    pub page_count: i64,
    pub freelist_pages: i64,
    pub freelist_bytes: u64,
    pub auto_vacuum_mode: String,
    pub journal_mode: String,
    pub request_records_count: i64,
    pub request_attempts_count: i64,
    pub response_states_count: i64,
    pub audit_log_count: i64,
}

/// 管理员可手动触发的数据库维护动作。
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MaintenanceAction {
    Checkpoint,
    IncrementalVacuum,
    Optimize,
}

/// 维护动作执行结果。
#[derive(Debug, Clone, serde::Serialize)]
pub struct MaintenanceResult {
    pub action: &'static str,
    pub detail: String,
}

/// 统一填充整点时间桶，首尾两桶可能不足一小时。
pub(crate) fn fill_trend(
    since: i64,
    now: i64,
    bucket: i64,
    buckets: &std::collections::BTreeMap<i64, (i64, i64, i64)>,
) -> Vec<TrendPoint> {
    ((since / bucket)..=(now / bucket))
        .map(|i| {
            let bucket_start = i * bucket;
            let (requests, success, disconnected) =
                buckets.get(&bucket_start).copied().unwrap_or_default();
            TrendPoint {
                bucket_start,
                requests,
                success,
                disconnected,
            }
        })
        .collect()
}

/// 最近邻分位，输入已排序，空样本不虚构 0ms。
pub(crate) fn percentile(sorted: &[i64], quantile: f64) -> Option<i64> {
    let index = (sorted.len().checked_sub(1)? as f64 * quantile).round() as usize;
    sorted.get(index).copied()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub struct TrendPoint {
    pub bucket_start: i64,
    pub requests: i64,
    pub success: i64,
    pub disconnected: i64,
}

/// 只缓存最终统计值，不重复复制、排序延迟样本。
#[derive(Debug, Clone, Default)]
pub struct OverviewStats {
    pub total: i64,
    pub success: i64,
    pub disconnected: i64,
    pub queue_timeouts: i64,
    pub avg_latency_ms: Option<i64>,
    pub p50_latency_ms: Option<i64>,
    pub p95_latency_ms: Option<i64>,
    pub latency_samples: usize,
    pub trend: Vec<TrendPoint>,
    pub recent_errors: Vec<RecentError>,
    pub recent_requests: Vec<RecentRequest>,
    pub failure_groups: Vec<FailureGroup>,
}

#[derive(Debug, Clone, serde::Serialize, sqlx::FromRow)]
pub struct RecentError {
    pub request_id: String,
    pub started_at: i64,
    pub logical_model: Option<String>,
    pub target_id: Option<String>,
    pub http_status: i64,
    pub error_code: Option<String>,
}

#[derive(Debug, Clone, serde::Serialize, sqlx::FromRow)]
pub struct RecentRequest {
    pub request_id: String,
    pub started_at: i64,
    pub logical_model: Option<String>,
    pub protocol: String,
    pub streaming: bool,
    pub duration_ms: i64,
    pub http_status: i64,
    pub error_code: Option<String>,
    pub attempts: i64,
}

#[derive(Debug, Clone, serde::Serialize, sqlx::FromRow)]
pub struct FailureGroup {
    pub group_id: Option<String>,
    pub logical_model: Option<String>,
    pub http_status: i64,
    pub error_code: Option<String>,
    pub failures: i64,
    pub last_at: i64,
}

/// 最近一条配置变化（§6.2）。
#[derive(Debug, Clone)]
pub struct AuditEntry {
    pub occurred_at: i64,
    pub actor: String,
    pub action: String,
    pub object: String,
    pub result: String,
}

/// 成本页的一行流量聚合：某分组某逻辑模型在某账号上的成功请求数（§6.8）。
#[derive(Debug, Clone)]
pub struct CostUsageRow {
    pub group_id: String,
    pub logical_model: String,
    pub account_id: String,
    pub requests: i64,
    /// request_records 不存 usage，恒为 0；留作阶段 5C 的分钟聚合接入口。
    pub tokens: i64,
    /// 该账号在该逻辑模型上按次计费的成功请求数。
    pub call_requests: i64,
    /// 该账号在该逻辑模型上累计按次花费（定点 10^6 原值之和）。
    pub call_cost_raw: i128,
}

/// 成本页的一行倍率样本：某分组某逻辑模型在某个有效倍率上的请求次数。
/// 加权均倍率按请求级样本平均，而不是按账号倍率平均（§6.8 口径）。
#[derive(Debug, Clone)]
pub struct CostSampleRow {
    pub group_id: String,
    pub logical_model: String,
    pub effective_multiplier: Multiplier,
    pub requests: i64,
    /// 这批请求发生时，同一逻辑模型内**最便宜合格目标**的有效倍率（§11.6）。
    ///
    /// 成本页的「还能再省多少」必须用它做基准，而不是从"实际用过的倍率"里取
    /// min——流量从没落到最便宜那个目标上时，后者算出的节省恒为 0。
    pub cheapest_available: Option<Multiplier>,
    /// 同上，最贵合格目标的倍率。
    pub dearest_available: Option<Multiplier>,
}

/// 成本页的一行按次价格样本：某分组某逻辑模型在某个有效按次价上的请求次数。
#[derive(Debug, Clone)]
pub struct CostCallSampleRow {
    pub group_id: String,
    pub logical_model: String,
    pub effective_call_price: Multiplier,
    pub requests: i64,
    pub cheapest_available: Option<Multiplier>,
    pub dearest_available: Option<Multiplier>,
}

/// 校准助手的一条对账记录（§6.8）。
#[derive(Debug, Clone)]
pub struct CalibrationRecord {
    pub id: String,
    pub account_id: String,
    pub logical_model: String,
    pub period_start: i64,
    pub period_end: i64,
    /// 对账区间内本账号在该模型上的网关侧请求数。
    pub gateway_requests: i64,
    /// 站点后台报的该模型扣费倍率（字符串十进制）。
    pub reported: String,
    /// 反算出的校准系数（字符串十进制）。
    pub calibration: String,
    pub created_at: i64,
}

/// 一条持久化的账号倍率状态（§11.4）。
#[derive(Debug, Clone)]
pub struct MultiplierSnapshotRow {
    pub account_id: String,
    /// 最后已知的**上游**倍率，尚未乘校准系数。
    pub multiplier: Multiplier,
    pub source: MultiplierMode,
    pub status: String,
    pub observed_at: Option<i64>,
    pub refreshed_at: i64,
    pub stale_since: Option<i64>,
    pub last_error: Option<String>,
}

/// 一条持久化的粘性绑定（§10.2）。
#[derive(Debug, Clone)]
pub struct StickyBindingRow {
    pub sticky_key: String,
    pub group_id: String,
    pub logical_model: String,
    pub target_id: String,
    /// 绑定的那把 Key（凭据摘要）。`None` 来自升级前的快照（§4.2.1）。
    pub credential_digest: Option<String>,
    pub bound_at: i64,
    pub last_used_at: i64,
    /// 最近一次真正换过目标的时刻；`None` 来自升级前的快照（§10.1 修订）。
    pub migrated_at: Option<i64>,
    /// 上次绑定时请求体的大小；`None` 来自升级前的快照（§10.1 修订）。
    pub context_bytes: Option<i64>,
}

/// 一条持久化的性能 EWMA 快照（§9.3）。
#[derive(Debug, Clone)]
pub struct PerfSnapshotRow {
    pub target_id: String,
    pub protocol: Protocol,
    pub streaming: bool,
    /// 累计采样条数（展示用）。
    pub samples: i64,
    /// 时间衰减后的样本权重（评分可信度判据，§9.4 修订）。
    pub weight: f64,
    /// 带时间衰减的**成功**样本权重：仅由成功观测推进，避免失败样本续命性能参照系。
    pub perf_weight: f64,
    pub success_rate: f64,
    pub first_token_ms: f64,
    /// 首字延迟一阶偏差 EWMA（毫秒），衡量尾延迟与抖动。
    pub first_token_dev_ms: f64,
    pub total_ms: f64,
    /// 总耗时一阶偏差 EWMA（毫秒），用于非流式尾延迟评估。
    pub total_dev_ms: f64,
    pub output_tps: f64,
    /// 缓存命中率的 EWMA（0-1）与「采到过几次命中率」（§9.4）。
    ///
    /// 两个都要存：命中率 0 是正常取值（冷前缀、不做缓存的站点），
    /// 只存命中率的话，重启后分不清「真没命中」和「上游从不报」。
    pub cache_hit: f64,
    pub cache_samples: i64,
    /// **真正的**最近一次采样时刻（不是快照写入时刻）。
    ///
    /// 必须单独存：`updated_at` 每 60 秒被刷成当前时间，拿它当采样时刻会让
    /// 几天没请求的目标看起来刚被采样过，时间衰减与探索口粮一起失效。
    /// 0 表示"不知道有多旧"，按陈旧处理。
    pub last_sample_at: i64,
    /// 最近一次成功采样时刻，用于衰减 `perf_weight`。
    pub last_success_at: i64,
    /// 仅由 `Rated` 观测累积的可靠性权重（`None` 表示旧快照兼容回退，`Some(0.0)` 表示仅有 `TimingOnly` 样本）。
    pub rated_weight: Option<f64>,
    /// 最近一次 `Rated` 采样时刻，用于衰减 `rated_weight`。
    pub last_rated_at: i64,
    pub updated_at: i64,
}

/// 一条 Responses 状态链记录（§15.1、§15.2）。
#[derive(Debug, Clone)]
pub struct ResponseStateRow {
    pub gateway_id: String,
    pub group_id: String,
    pub logical_model: String,
    pub account_id: Option<String>,
    pub target_id: Option<String>,
    /// 创建这条响应时用的那把 Key 的行 ID（§4.2.1、§15.1）。
    ///
    /// 上游的 `resp_xxx` 是**凭据隔离**的资源：生命周期代理（retrieve /
    /// input_items / cancel / delete）与链式续写都必须回到同一把 Key，否则
    /// 上游只会回 404。多 Key 账号里"账号对但 Key 不对"是最容易被误判成
    /// "响应已过期"的一种现场。
    pub key_id: Option<String>,
    pub endpoint: Option<String>,
    pub upstream_id: Option<String>,
    /// 加密的可重放正文。`None` 即 store:false 或保留期为 0 的最小定位模式。
    pub sealed_body: Option<Vec<u8>>,
    /// 生成该响应的入口协议。
    pub protocol: Option<String>,
    pub created_at: i64,
    pub expires_at: i64,
}

/// 一条异步生图任务的定位记录（§14.9）。
///
/// 只回答"这个任务该问哪个账号、用哪把 Key"，不保存任务结果与正文：结果留在
/// 上游，这里过期就按"任务不存在"处理。
#[derive(Debug, Clone, PartialEq)]
pub struct ImageTaskRow {
    /// 上游签发的任务 ID（客户端轮询时用的就是它）。
    pub task_id: String,
    /// 下单所属分组：轮询必须来自同一个分组（§26.8）。
    pub group_id: String,
    pub account_id: String,
    pub target_id: Option<String>,
    pub upstream_model: Option<String>,
    /// 下单那把 Key 的凭据摘要（§4.2.1）。为空只可能出现在老记录上：轮询会
    /// 退回账号的第一把 Key——那可能被上游当成"没这个任务"。
    pub key_digest: Option<String>,
    pub created_at: i64,
    pub expires_at: i64,
}

/// 统一上游异步/有状态资源的定位记录（v30）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UpstreamResourceRow {
    pub group_id: String,
    pub kind: String,
    pub resource_id: String,
    pub account_id: String,
    pub target_id: String,
    pub key_digest: String,
    pub logical_model: String,
    pub upstream_model: String,
    pub protocol: String,
    pub endpoint: String,
    pub meta_json: Option<String>,
    pub created_at: i64,
    pub expires_at: i64,
}

/// 备份 JSON 对象里的字符串字段；缺失按空串处理（恢复前的校验应已兜底）。
fn str_field(object: &serde_json::Value, key: &str) -> String {
    object
        .get(key)
        .and_then(serde_json::Value::as_str)
        .unwrap_or_default()
        .to_string()
}

fn str_opt_field(object: &serde_json::Value, key: &str) -> Option<String> {
    object
        .get(key)
        .and_then(serde_json::Value::as_str)
        .map(str::to_string)
}

fn int_field(object: &serde_json::Value, key: &str) -> i64 {
    object
        .get(key)
        .and_then(serde_json::Value::as_i64)
        .unwrap_or_default()
}

/// 取整数，缺字段时用给定默认值。
///
/// 恢复旧备份时用得上：新增列在老备份里不存在，直接取 0 会悄悄改掉语义
/// （比如 `max_wait_secs=0` 表示"跟随请求总超时"，而不是默认的 60 秒）。
fn int_field_or(object: &serde_json::Value, key: &str, fallback: i64) -> i64 {
    object
        .get(key)
        .and_then(serde_json::Value::as_i64)
        .unwrap_or(fallback)
}

fn int_opt_field(object: &serde_json::Value, key: &str) -> Option<i64> {
    object.get(key).and_then(serde_json::Value::as_i64)
}

fn bool_field(object: &serde_json::Value, key: &str) -> bool {
    bool_field_or(object, key, false)
}

fn bool_field_or(object: &serde_json::Value, key: &str, default: bool) -> bool {
    match object.get(key) {
        Some(serde_json::Value::Bool(b)) => *b,
        Some(serde_json::Value::Number(n)) => n.as_i64().map(|v| v != 0).unwrap_or(default),
        _ => default,
    }
}

#[cfg(test)]
mod bool_field_tests {
    use super::bool_field_or;
    use serde_json::json;

    #[test]
    fn enforces_boolean_integer_and_default_roundtrip() {
        assert!(!bool_field_or(&json!({"f": 0}), "f", true));
        assert!(bool_field_or(&json!({"f": 1}), "f", false));
        assert!(!bool_field_or(&json!({"f": false}), "f", true));
        assert!(bool_field_or(&json!({"f": true}), "f", false));
        assert!(bool_field_or(&json!({}), "f", true));
    }
}

fn row_to_record(row: &sqlx::sqlite::SqliteRow) -> Result<RequestRecord> {
    let protocol: String = row.try_get("protocol")?;
    Ok(RequestRecord {
        request_id: row.try_get("request_id")?,
        started_at: row.try_get("started_at")?,
        duration_ms: row.try_get("duration_ms")?,
        protocol: Protocol::parse(&protocol)
            .with_context(|| format!("数据库中的协议无法识别：{protocol}"))?,
        streaming: row.try_get("streaming")?,
        group_id: row.try_get("group_id")?,
        logical_model: row.try_get("logical_model")?,
        target_id: row.try_get("target_id")?,
        account_id: row.try_get("account_id")?,
        upstream_model: row.try_get("upstream_model")?,
        request_bytes: row.try_get("request_bytes")?,
        upstream_status: row.try_get("upstream_status")?,
        http_status: row.try_get("http_status")?,
        error_code: row.try_get("error_code")?,
        endpoint: row.try_get("endpoint")?,
        degraded: row.try_get("degraded")?,
        effective_multiplier: row
            .try_get::<Option<i64>, _>("effective_multiplier")?
            .map(Multiplier::from_raw),
        cheapest_multiplier: row
            .try_get::<Option<i64>, _>("cheapest_multiplier")?
            .map(Multiplier::from_raw),
        dearest_multiplier: row
            .try_get::<Option<i64>, _>("dearest_multiplier")?
            .map(Multiplier::from_raw),
        effective_call_price: row
            .try_get::<Option<i64>, _>("effective_call_price")?
            .map(Multiplier::from_raw),
        cheapest_call_price: row
            .try_get::<Option<i64>, _>("cheapest_call_price")?
            .map(Multiplier::from_raw),
        dearest_call_price: row
            .try_get::<Option<i64>, _>("dearest_call_price")?
            .map(Multiplier::from_raw),
        attempts: row.try_get("attempts")?,
        queued_ms: row.try_get("queued_ms")?,
        sticky_hit: row.try_get("sticky_hit")?,
        sticky_kept: row.try_get("sticky_kept")?,
        first_token_ms: row.try_get("first_token_ms")?,
        input_tokens: row.try_get("input_tokens")?,
        output_tokens: row.try_get("output_tokens")?,
        config_version: row.try_get("config_version")?,
        sticky_wait_ms: row.try_get("sticky_wait_ms")?,
        sticky_freshness: row.try_get("sticky_freshness")?,
        sticky_origin: row.try_get("sticky_origin")?,
        output_tps: row.try_get("output_tps")?,
        cache_read_tokens: row.try_get("cache_read_tokens")?,
        cache_write_tokens: row.try_get("cache_write_tokens")?,
        reasoning_tokens: row.try_get("reasoning_tokens")?,
        multiplier_source: row.try_get("multiplier_source")?,
        quota_status: row.try_get("quota_status")?,
        filter_summary: row.try_get("filter_summary")?,
        filter_details: row.try_get("filter_details")?,
        selected_layer: row.try_get("selected_layer")?,
        key_id: row.try_get("key_id")?,
        key_label: row.try_get("key_label")?,
        effort_retries: row.try_get("effort_retries")?,
        // 尝试明细由 `attach_attempts` 单独填充。
        attempts_detail: Vec::new(),
    })
}

/// 生成领域对象 ID，供上层构造新记录时使用。
pub mod ids {
    pub fn group() -> String {
        super::new_id("grp")
    }
    pub fn account() -> String {
        super::new_id("acc")
    }
    pub fn logical_model() -> String {
        super::new_id("lm")
    }
    pub fn target() -> String {
        super::new_id("tgt")
    }
    /// 账号内的一把 Key（§4.2.1）。
    pub fn account_key() -> String {
        super::new_id("key")
    }
    pub fn calibration() -> String {
        super::new_id("cal")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::{
        Account, DispatchTarget, Group, Limits, LogicalModel, Multiplier, MultiplierMode, Protocol,
        SchedulingWeights,
    };
    use time::OffsetDateTime;

    async fn store() -> Store {
        Store::new(crate::storage::open_in_memory().await.unwrap())
    }

    fn sample_group() -> Group {
        Group {
            id: ids::group(),
            name: "主力".into(),
            key_prefix: "akh-abcdefg".into(),
            key_digest_hex: "digest-1".into(),
            multiplier_limit: Multiplier::ONE,
            weights: SchedulingWeights::default(),
            queue_capacity: crate::domain::QUEUE_UNLIMITED,
            max_wait_secs: 60,
            allow_managed_background: false,
            allow_degrade: true,
            downstream_group_id: None,
            downstream_group_name: None,
            enforce_downstream_price: true,
            call_price_limit: None,
            per_call_lowest_price_first: false,
            created_at: OffsetDateTime::now_utc(),
        }
    }

    fn sample_account(group_id: &str) -> Account {
        Account {
            id: ids::account(),
            group_id: Some(group_id.into()),
            name: "账号A".into(),
            base_url: "https://api.anthropic.com".into(),
            management_url: None,
            preferred_protocol: Protocol::AnthropicMessages,
            adaptive_protocol: true,
            media_capabilities: None,
            default_priority: 50,
            calibration: Multiplier::ONE,
            multiplier_mode: MultiplierMode::Manual,
            manual_multiplier: Multiplier::parse("0.5").unwrap(),
            new_api_user_id: None,
            new_api_group: None,
            limits: Limits::default(),
            allow_private_network: false,
            enabled: true,
            is_backup: false,
            hide_original: false,
            auto_sync: false,
            model_synced_at: None,
            created_at: OffsetDateTime::now_utc(),
        }
    }

    fn key(id: &str, sealed: &[u8], enabled: bool) -> AccountKeyWrite {
        AccountKeyWrite {
            id: id.into(),
            label: String::new(),
            sealed_key: sealed.to_vec(),
            credential_digest: String::new(),
            limits: Limits::default(),
            enabled,
        }
    }

    #[tokio::test]
    async fn first_admin_can_only_be_created_once() {
        let store = store().await;
        assert!(store.needs_setup().await.unwrap());
        store.create_admin("admin", "hash").await.unwrap();
        assert!(!store.needs_setup().await.unwrap());
        assert!(store.create_admin("other", "hash").await.is_err());
    }

    #[tokio::test]
    async fn group_roundtrips_with_fixed_point_multiplier() {
        let store = store().await;
        let mut group = sample_group();
        group.multiplier_limit = Multiplier::parse("0.823456").unwrap();
        store.insert_group(&group).await.unwrap();

        let loaded = store.list_groups().await.unwrap();
        assert_eq!(loaded.len(), 1);
        assert_eq!(loaded[0].multiplier_limit, group.multiplier_limit);
        assert_eq!(loaded[0].weights, SchedulingWeights::default());
    }

    /// 删分组不再删账号：账号回到未分配，逻辑模型与目标随分组消失（§4.2.3）。
    #[tokio::test]
    async fn deleting_a_group_unassigns_its_accounts() {
        let store = store().await;
        let group = sample_group();
        store.insert_group(&group).await.unwrap();
        let account = sample_account(&group.id);
        store.insert_account(&account).await.unwrap();
        store
            .replace_account_keys(&account.id, &[key("k1", b"sealed", true)])
            .await
            .unwrap();

        let model = LogicalModel {
            id: ids::logical_model(),
            group_id: group.id.clone(),
            name: "claude-sonnet-4-5".into(),
            enabled: true,
            call_price_limit: None,
            created_at: OffsetDateTime::now_utc(),
        };
        store.insert_logical_model(&model).await.unwrap();
        store
            .insert_target(&DispatchTarget {
                id: ids::target(),
                logical_model_id: model.id.clone(),
                account_id: account.id.clone(),
                upstream_model: "claude-sonnet-4-5-20250929".into(),
                limits: Limits::default(),
                enabled: true,
                created_at: OffsetDateTime::now_utc(),
            })
            .await
            .unwrap();

        assert!(store.delete_group(&group.id).await.unwrap());
        let accounts = store.list_accounts().await.unwrap();
        assert_eq!(accounts.len(), 1);
        assert_eq!(accounts[0].group_id, None);
        assert!(store.list_logical_models().await.unwrap().is_empty());
        assert!(store.list_targets().await.unwrap().is_empty());
        assert_eq!(
            store
                .list_account_key_rows(&account.id)
                .await
                .unwrap()
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn request_records_are_batched_and_pruned() {
        let store = store().await;
        let records: Vec<_> = (0..3)
            .map(|i| RequestRecord {
                request_id: format!("req_{i}"),
                started_at: 1_000 + i,
                duration_ms: 12,
                protocol: Protocol::OpenAiChat,
                streaming: false,
                group_id: None,
                logical_model: Some("glm-4.6".into()),
                target_id: None,
                account_id: None,
                upstream_model: None,
                request_bytes: 512,
                upstream_status: Some(200),
                http_status: 200,
                error_code: None,
                endpoint: Some("chat_completions".into()),
                degraded: None,
                effective_multiplier: Some(Multiplier::parse("0.5").unwrap()),
                cheapest_multiplier: Some(Multiplier::parse("0.5").unwrap()),
                dearest_multiplier: Some(Multiplier::ONE),
                effective_call_price: None,
                cheapest_call_price: None,
                dearest_call_price: None,
                attempts: 1,
                first_token_ms: None,
                input_tokens: None,
                output_tokens: None,
                config_version: None,
                cache_read_tokens: None,
                cache_write_tokens: None,
                reasoning_tokens: None,
                sticky_wait_ms: None,
                sticky_freshness: None,
                sticky_origin: None,
                output_tps: None,
                multiplier_source: None,
                quota_status: None,
                filter_summary: None,
                filter_details: None,
                selected_layer: None,
                key_id: None,
                key_label: None,
                effort_retries: 0,
                attempts_detail: Vec::new(),
                queued_ms: 0,
                sticky_hit: false,

                sticky_kept: None,
            })
            .collect();
        store.insert_request_records(&records).await.unwrap();

        let listed = store.list_request_records(10, 0).await.unwrap();
        assert_eq!(listed.len(), 3);
        assert_eq!(listed[0].request_id, "req_2", "应当按开始时间倒序");
        assert_eq!(
            listed[0].dearest_multiplier,
            Some(Multiplier::ONE),
            "成本基准倍率只能在请求发生时记录，事后无法重算"
        );

        assert_eq!(store.prune_request_records(1_002, 100).await.unwrap(), 2);
        assert_eq!(store.list_request_records(10, 0).await.unwrap().len(), 1);
    }

    /// 超过上限的状态正文不落库，只保留定位映射（§15.2）。
    #[tokio::test]
    async fn oversized_response_state_bodies_fall_back_to_the_minimal_mapping() {
        let store = store().await;
        let row = |id: &str, size: usize| ResponseStateRow {
            gateway_id: id.into(),
            group_id: "g".into(),
            logical_model: "m".into(),
            account_id: None,
            target_id: None,
            key_id: None,
            endpoint: None,
            upstream_id: Some("up".into()),
            sealed_body: Some(vec![0u8; size]),
            protocol: None,
            created_at: 0,
            expires_at: i64::MAX,
        };
        store
            .upsert_response_state(&row("small", 16))
            .await
            .unwrap();
        store
            .upsert_response_state(&row("huge", MAX_RESPONSE_STATE_BODY + 1))
            .await
            .unwrap();
        let small = store.response_state("small", "g").await.unwrap().unwrap();
        assert!(small.sealed_body.is_some());
        let huge = store.response_state("huge", "g").await.unwrap().unwrap();
        assert!(huge.sealed_body.is_none(), "超限正文不能落库");
        assert_eq!(huge.upstream_id.as_deref(), Some("up"), "定位映射保留");
    }

    /// 中断的请求（响应头 200、但带错误码）不得被算成成功（§6.2、§6.8、§22）。
    ///
    /// 线上真实故障：Codex 掉线时 Akhub 记成 200 成功，概览的成功率与成本页
    /// 的流量占比因此长期偏高。判定必须同时看状态码与错误码。
    #[tokio::test]
    async fn an_aborted_request_is_not_counted_as_success() {
        let store = store().await;
        let mut records = Vec::new();
        for (index, (status, error)) in [
            (200, None),
            (200, Some("client_gone")),
            (200, Some("upstream_protocol_error")),
            (500, Some("internal_error")),
        ]
        .into_iter()
        .enumerate()
        {
            records.push(RequestRecord {
                request_id: format!("req_{index}"),
                started_at: 1_000 + index as i64,
                duration_ms: 20,
                protocol: Protocol::OpenAiResponses,
                streaming: true,
                group_id: Some("g".into()),
                logical_model: Some("m".into()),
                target_id: Some("tgt-a".into()),
                account_id: Some("acc".into()),
                upstream_model: Some("m".into()),
                request_bytes: 256,
                upstream_status: Some(200),
                http_status: status,
                error_code: error.map(str::to_string),
                endpoint: Some("responses".into()),
                degraded: None,
                effective_multiplier: Some(Multiplier::ONE),
                cheapest_multiplier: Some(Multiplier::ONE),
                dearest_multiplier: Some(Multiplier::ONE),
                effective_call_price: None,
                cheapest_call_price: None,
                dearest_call_price: None,
                attempts: 1,
                first_token_ms: None,
                input_tokens: Some(10),
                output_tokens: Some(5),
                config_version: None,
                cache_read_tokens: None,
                cache_write_tokens: None,
                reasoning_tokens: None,
                sticky_wait_ms: None,
                sticky_freshness: None,
                sticky_origin: None,
                output_tps: None,
                multiplier_source: None,
                quota_status: None,
                filter_summary: None,
                filter_details: None,
                selected_layer: None,
                key_id: None,
                key_label: None,
                effort_retries: 0,
                attempts_detail: Vec::new(),
                queued_ms: 0,
                sticky_hit: false,

                sticky_kept: None,
            });
        }
        store.insert_request_records(&records).await.unwrap();

        // 只有第一条（2xx 且无错误码）算成功。
        let stats = store.overview_stats(0, 2_000, 3_600).await.unwrap();
        assert_eq!(stats.total, 4);
        assert_eq!(stats.success, 1, "带错误码的 200 不是成功");

        assert_eq!(stats.disconnected, 1);
        assert_eq!(stats.failure_groups.len(), 2);
        assert_eq!(stats.recent_requests.len(), 4);
        assert_eq!(stats.latency_samples, 4);
        let bounded = store.overview_stats(1_001, 1_002, 3600).await.unwrap();
        assert_eq!(
            (bounded.total, bounded.success, bounded.disconnected),
            (2, 0, 1)
        );
        assert_eq!(bounded.failure_groups.len(), 1);
        assert_eq!(bounded.recent_requests.len(), 2);
        let trend = stats.trend;
        assert_eq!(trend.iter().map(|p| p.success).sum::<i64>(), 1);

        // 成本口径：中断的请求没有产生可归因的消耗，不得进流量占比。
        let usage = store.cost_usage(0).await.unwrap();
        assert_eq!(usage.len(), 1);
        assert_eq!(usage[0].requests, 1);
        let samples = store.cost_multiplier_samples(0).await.unwrap();
        assert_eq!(samples.len(), 1);
        assert_eq!(samples[0].requests, 1);
    }

    #[tokio::test]
    async fn stale_snapshots_are_not_loaded_back_after_a_restart() {
        let store = store().await;
        let group = sample_group();
        store.insert_group(&group).await.unwrap();
        let account = sample_account(&group.id);
        store.insert_account(&account).await.unwrap();
        let model = LogicalModel {
            id: ids::logical_model(),
            group_id: group.id.clone(),
            name: "glm-4.6".into(),
            enabled: true,
            call_price_limit: None,
            created_at: OffsetDateTime::now_utc(),
        };
        store.insert_logical_model(&model).await.unwrap();
        let target = DispatchTarget {
            id: ids::target(),
            logical_model_id: model.id.clone(),
            account_id: account.id.clone(),
            upstream_model: "glm-4.6".into(),
            limits: Limits::default(),
            enabled: true,
            created_at: OffsetDateTime::now_utc(),
        };
        store.insert_target(&target).await.unwrap();

        let fresh = PerfSnapshotRow {
            target_id: target.id.clone(),
            protocol: Protocol::OpenAiChat,
            streaming: true,
            samples: 30,
            weight: 28.5,
            perf_weight: 27.0,
            success_rate: 0.98,
            first_token_ms: 900.0,
            first_token_dev_ms: 120.0,
            total_ms: 4_000.0,
            total_dev_ms: 450.0,
            output_tps: 42.0,
            cache_hit: 0.62,
            cache_samples: 12,
            last_sample_at: 9_990,
            last_success_at: 9_980,
            rated_weight: Some(25.0),
            last_rated_at: 9_970,
            updated_at: 10_000,
        };
        let stale = PerfSnapshotRow {
            streaming: false,
            updated_at: 100,
            ..fresh.clone()
        };
        store.save_perf_snapshots(&[fresh, stale]).await.unwrap();

        // 超过保鲜期的快照宁可丢弃也不能拿来打分（§20.1）。
        let loaded = store.load_perf_snapshots(1_000).await.unwrap();
        assert_eq!(loaded.len(), 1);
        assert!(loaded[0].streaming);
        // 时间衰减权重与**真正的**采样时刻必须往返（§9.4 修订）：拿
        // updated_at 冒充采样时刻会让陈旧目标在重启后假装新鲜。
        assert!((loaded[0].weight - 28.5).abs() < 1e-9);
        assert!((loaded[0].perf_weight - 27.0).abs() < 1e-9);
        assert_eq!(loaded[0].last_sample_at, 9_990);
        assert_eq!(loaded[0].last_success_at, 9_980);
        // 命中率与它的样本数也必须往返：只存命中率的话，重启后 0 分不清
        // 「真没命中」和「上游从不报」（§9.4）。
        assert!((loaded[0].cache_hit - 0.62).abs() < 1e-9);
        assert_eq!(loaded[0].cache_samples, 12);
        assert_eq!(store.prune_perf_snapshots(1_000).await.unwrap(), 1);
    }

    #[tokio::test]
    async fn sticky_bindings_survive_a_reload_but_expire_and_follow_deletions() {
        let store = store().await;
        let group = sample_group();
        store.insert_group(&group).await.unwrap();
        let account = sample_account(&group.id);
        store.insert_account(&account).await.unwrap();
        let model = LogicalModel {
            id: ids::logical_model(),
            group_id: group.id.clone(),
            name: "glm-4.6".into(),
            enabled: true,
            call_price_limit: None,
            created_at: OffsetDateTime::now_utc(),
        };
        store.insert_logical_model(&model).await.unwrap();
        let target = DispatchTarget {
            id: ids::target(),
            logical_model_id: model.id.clone(),
            account_id: account.id.clone(),
            upstream_model: "glm-4.6".into(),
            limits: Limits::default(),
            enabled: true,
            created_at: OffsetDateTime::now_utc(),
        };
        store.insert_target(&target).await.unwrap();

        store
            .save_sticky_bindings(&[
                StickyBindingRow {
                    sticky_key: "prefix-a".into(),
                    group_id: group.id.clone(),
                    logical_model: "glm-4.6".into(),
                    target_id: target.id.clone(),
                    credential_digest: Some("d1".into()),
                    bound_at: 9_000,
                    last_used_at: 10_000,
                    migrated_at: Some(8_000),
                    context_bytes: Some(1_200_000),
                },
                StickyBindingRow {
                    sticky_key: "prefix-old".into(),
                    group_id: group.id.clone(),
                    logical_model: "glm-4.6".into(),
                    target_id: target.id.clone(),
                    credential_digest: None,
                    bound_at: 10,
                    last_used_at: 20,
                    migrated_at: None,
                    context_bytes: None,
                },
            ])
            .await
            .unwrap();

        let loaded = store.load_sticky_bindings(1_000).await.unwrap();
        assert_eq!(loaded.len(), 1);
        assert_eq!(loaded[0].sticky_key, "prefix-a");

        // 目标被删除后，指向它的绑定必须一起消失，否则重启会复活一个死目标。
        let mut tx = store.begin_config().await.unwrap();
        tx.apply_config_delta(&[], &[], std::slice::from_ref(&target.id), &[])
            .await
            .unwrap();
        tx.commit().await.unwrap();
        assert_eq!(store.prune_sticky_bindings(0).await.unwrap(), 2);
    }

    #[tokio::test]
    async fn status_filter_respects_stream_error_code_on_http_200_and_storage_stats_work() {
        let store = store().await;
        let base = RequestRecord {
            request_id: "req-ok".into(),
            started_at: 10_000,
            duration_ms: 420,
            protocol: Protocol::AnthropicMessages,
            streaming: true,
            group_id: Some("g1".into()),
            logical_model: Some("claude-sonnet".into()),
            target_id: Some("t1".into()),
            account_id: Some("a1".into()),
            upstream_model: Some("claude-sonnet".into()),
            request_bytes: 256,
            upstream_status: Some(200),
            http_status: 200,
            error_code: None,
            endpoint: Some("messages".into()),
            degraded: None,
            effective_multiplier: None,
            cheapest_multiplier: None,
            dearest_multiplier: None,
            effective_call_price: None,
            cheapest_call_price: None,
            dearest_call_price: None,
            attempts: 1,
            first_token_ms: Some(120),
            input_tokens: None,
            output_tokens: None,
            config_version: None,
            cache_read_tokens: None,
            cache_write_tokens: None,
            reasoning_tokens: None,
            sticky_wait_ms: None,
            sticky_freshness: None,
            sticky_origin: None,
            output_tps: None,
            multiplier_source: None,
            quota_status: None,
            filter_summary: None,
            filter_details: None,
            selected_layer: None,
            key_id: Some("k1".into()),
            key_label: Some("primary".into()),
            effort_retries: 0,
            attempts_detail: Vec::new(),
            queued_ms: 0,
            sticky_hit: false,
            sticky_kept: None,
        };
        let mut midstream_broken = base.clone();
        midstream_broken.request_id = "req-200-broken".into();
        midstream_broken.started_at = 10_001;
        midstream_broken.error_code = Some("upstream_broken".into());

        store
            .insert_request_records(&[base, midstream_broken])
            .await
            .unwrap();

        let (ok_rows, ok_total) = store
            .list_request_records_filtered(
                &RequestFilter {
                    status: Some("ok".into()),
                    ..Default::default()
                },
                10,
                0,
            )
            .await
            .unwrap();
        assert_eq!(ok_total, 1);
        assert_eq!(ok_rows[0].request_id, "req-ok");

        let (err_rows, err_total) = store
            .list_request_records_filtered(
                &RequestFilter {
                    status: Some("error".into()),
                    ..Default::default()
                },
                10,
                0,
            )
            .await
            .unwrap();
        assert_eq!(err_total, 1);
        assert_eq!(err_rows[0].request_id, "req-200-broken");

        let stats = store
            .storage_stats(std::path::Path::new("/nonexistent-in-memory"))
            .await
            .unwrap();
        assert_eq!(stats.request_records_count, 2);

        let maint = store
            .run_maintenance(MaintenanceAction::Optimize)
            .await
            .unwrap();
        assert_eq!(maint.action, "optimize");
    }

    #[tokio::test]
    async fn insert_request_records_handles_fresh_and_overwrite_attempts_cleanly() {
        let store = Store::new(crate::storage::open_in_memory().await.unwrap());
        let attempt = |seq: i64, outcome: &str| AttemptRecord {
            seq,
            target_id: Some("tgt_1".into()),
            account_id: Some("acc_1".into()),
            key_id: None,
            key_label: None,
            upstream_model: Some("gpt-6".into()),
            endpoint: Some("responses".into()),
            started_at: 1_000 + seq,
            duration_ms: 100,
            outcome: outcome.into(),
            error_code: None,
            upstream_status: Some(200),
            effort: None,
            counts_against_budget: true,
        };
        let mut first = crate::app::recorder::tests::record("req-overwrite");
        first.attempts = 2;
        first.attempts_detail = vec![attempt(1, "failed"), attempt(2, "ok")];
        store.insert_request_records(&[first]).await.unwrap();

        let rows = store.list_request_records(10, 0).await.unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].attempts_detail.len(), 2);

        // 覆写同 request_id 且尝试列表变短：旧的 seq=2 必须被清除，不得遗留脏行。
        let mut updated = crate::app::recorder::tests::record("req-overwrite");
        updated.http_status = 503;
        updated.attempts = 1;
        updated.attempts_detail = vec![attempt(1, "failed")];
        store.insert_request_records(&[updated]).await.unwrap();

        let rows = store.list_request_records(10, 0).await.unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].http_status, 503);
        assert_eq!(rows[0].attempts_detail.len(), 1);
        assert_eq!(rows[0].attempts_detail[0].seq, 1);
    }

    #[tokio::test]
    async fn update_upstream_resource_meta_does_not_resurrect_deleted_row() {
        let store = Store::new(crate::storage::open_in_memory().await.unwrap());
        let row = UpstreamResourceRow {
            group_id: "grp_1".into(),
            kind: "video".into(),
            resource_id: "vid_1".into(),
            account_id: "acc_1".into(),
            target_id: "tgt_1".into(),
            key_digest: "kd_1".into(),
            logical_model: "m".into(),
            upstream_model: "u".into(),
            protocol: "openai_chat".into(),
            endpoint: "videos_create".into(),
            meta_json: Some("{\"a\":1}".into()),
            created_at: 100,
            expires_at: 9_999_999_999,
        };
        store.upsert_upstream_resource(&row).await.unwrap();
        assert!(
            store
                .update_upstream_resource_meta(
                    "grp_1",
                    "video",
                    "vid_1",
                    "acc_1",
                    Some("{\"a\":2}")
                )
                .await
                .unwrap()
        );
        let loaded = store
            .lookup_upstream_resource("grp_1", "video", "vid_1", 200)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(loaded.meta_json.as_deref(), Some("{\"a\":2}"));

        assert!(
            store
                .delete_upstream_resource("grp_1", "video", "vid_1", "acc_1")
                .await
                .unwrap()
        );
        assert!(
            !store
                .update_upstream_resource_meta(
                    "grp_1",
                    "video",
                    "vid_1",
                    "acc_1",
                    Some("{\"a\":3}")
                )
                .await
                .unwrap()
        );
        assert!(
            store
                .lookup_upstream_resource("grp_1", "video", "vid_1", 200)
                .await
                .unwrap()
                .is_none(),
            "已删除的资源定位不得被旧轮询元数据回写复活"
        );
    }
}

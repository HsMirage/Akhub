//! 独立的客户端授权。只保存摘要，不复用分组密钥或管理员会话。
use axum::{
    Json,
    extract::{Path, State},
    http::{StatusCode, header},
    response::{IntoResponse, Response},
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use zeroize::Zeroizing;

use super::Endpoint;
use crate::{
    admin::{Admin, AdminError, AdminResult},
    app::SharedState,
    security::{self, keyring::MCP_CLIENTS_KEY},
    storage::{ConfigTx, now_unix},
};

const PREFIX: &str = "akhmcp_";
const MAX_CLIENTS: usize = 32;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Default, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Access {
    #[default]
    Read,
    Manage,
}

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Client {
    pub id: String,
    name: String,
    pub group_id: Option<String>,
    pub access: Access,
    pub origin: String,
    created_at: i64,
    pub expires_at: i64,
}

impl Client {
    pub fn actor(&self) -> String {
        format!("mcp:{}", self.id)
    }

    pub fn allows(&self, id: &str) -> bool {
        self.group_id.as_deref().is_none_or(|bound| bound == id)
    }

    pub fn can_manage(&self) -> bool {
        self.access == Access::Manage && self.group_id.is_some()
    }

    pub fn group(&self, requested: Option<&str>) -> AdminResult<String> {
        let id = requested
            .or(self.group_id.as_deref())
            .ok_or_else(|| AdminError::bad_request("请指定 group_id"))?;
        if !self.allows(id) {
            return Err(denied());
        }
        Ok(id.to_owned())
    }

    /// 再次核对写事务中的授权，排除校验后、提交前已撤销或过期的情况。
    pub async fn check_write(&self, tx: &mut ConfigTx, id: &str) -> AdminResult<()> {
        if self.can_manage()
            && self.allows(id)
            && load(tx).await?.iter().any(|r| {
                r.client.id == self.id
                    && r.client.group_id.as_deref() == Some(id)
                    && r.client.can_manage()
                    && r.client.expires_at > now_unix()
            })
        {
            Ok(())
        } else {
            Err(denied())
        }
    }
}

pub(super) fn denied() -> AdminError {
    AdminError::new(StatusCode::FORBIDDEN, "MCP 客户端无权访问该资源")
}

#[derive(Serialize, Deserialize)]
struct Stored {
    client: Client,
    digest: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Create {
    name: String,
    #[serde(default)]
    access: Access,
    group_id: Option<String>,
    days: u16,
}

fn parse(raw: Option<String>) -> AdminResult<Vec<Stored>> {
    match raw {
        Some(v) => serde_json::from_str(&v).map_err(AdminError::internal),
        None => Ok(Vec::new()),
    }
}

async fn load(tx: &mut ConfigTx) -> AdminResult<Vec<Stored>> {
    parse(
        tx.get_app_setting(MCP_CLIENTS_KEY)
            .await
            .map_err(AdminError::internal)?,
    )
}

async fn save(tx: &mut ConfigTx, entries: &[Stored]) -> AdminResult<()> {
    let body = serde_json::to_string(entries).map_err(AdminError::internal)?;
    tx.set_app_setting(MCP_CLIENTS_KEY, &body)
        .await
        .map_err(AdminError::internal)
}

async fn stored(state: &SharedState) -> AdminResult<Vec<Stored>> {
    parse(
        state
            .store
            .app_setting(MCP_CLIENTS_KEY)
            .await
            .map_err(AdminError::internal)?,
    )
}

pub(super) async fn authenticate(
    state: &SharedState,
    token: &str,
    endpoint: &Endpoint,
) -> AdminResult<Client> {
    if token.len() != PREFIX.len() + 43 || !token.starts_with(PREFIX) {
        return Err(AdminError::unauthorized("需要有效的 MCP 凭据"));
    }
    let digest = state.key_digest.digest_hex(token);
    let now = now_unix();
    let mut found = None;
    for row in stored(state).await? {
        if security::ct_eq(row.digest.as_bytes(), digest.as_bytes())
            && row.client.expires_at > now
            && row.client.origin == endpoint.0
        {
            found = Some(row.client);
        }
    }
    found.ok_or_else(|| AdminError::unauthorized("需要有效的 MCP 凭据"))
}

pub(super) async fn list(State(state): State<SharedState>, _: Admin) -> AdminResult<Json<Value>> {
    let rows = stored(&state)
        .await?
        .into_iter()
        .map(|r| r.client)
        .collect::<Vec<_>>();
    Ok(Json(
        json!({"clients":rows,"now":now_unix(),"limit":MAX_CLIENTS}),
    ))
}

pub(super) async fn create(
    State(state): State<SharedState>,
    admin: Admin,
    endpoint: Endpoint,
    Json(input): Json<Create>,
) -> AdminResult<Response> {
    let name = input.name.trim();
    if name.is_empty() || name.chars().count() > 48 || name.chars().any(char::is_control) {
        return Err(AdminError::bad_request("客户端名称应为 1 到 48 个可见字符"));
    }
    if !(1..=90).contains(&input.days) {
        return Err(AdminError::bad_request("有效期应为 1 到 90 天"));
    }
    if input.access == Access::Manage && input.group_id.is_none() {
        return Err(AdminError::bad_request("维护权限必须限定到单个分组"));
    }
    let now = now_unix();
    let client = Client {
        id: format!("mcp_{}", ulid::Ulid::generate()),
        name: name.to_owned(),
        group_id: input.group_id,
        access: input.access,
        origin: endpoint.0,
        created_at: now,
        expires_at: now + i64::from(input.days) * 86400,
    };
    let random = security::random_bytes(32).map_err(AdminError::internal)?;
    let token = Zeroizing::new(format!("{PREFIX}{}", URL_SAFE_NO_PAD.encode(&*random)));
    let digest = state.key_digest.digest_hex(&token);
    state
        .write_config(admin.revision, async |tx| -> AdminResult<()> {
            if let Some(id) = &client.group_id
                && !tx
                    .list_groups()
                    .await
                    .map_err(AdminError::internal)?
                    .iter()
                    .any(|g| g.id == *id)
            {
                return Err(AdminError::bad_request("分组不存在"));
            }
            let mut rows = load(tx).await?;
            rows.retain(|r| r.client.expires_at > now);
            if rows.len() >= MAX_CLIENTS {
                return Err(AdminError::bad_request(
                    "客户端已达上限，请先撤销不用的授权",
                ));
            }
            rows.push(Stored {
                client: client.clone(),
                digest,
            });
            save(tx, &rows).await?;
            tx.audit(&admin.username, "create_mcp_client", &client.id)
                .await
                .map_err(AdminError::internal)
        })
        .await?;
    Ok((
        [(header::CACHE_CONTROL, "no-store")],
        Json(json!({"client":client,"token":token.as_str()})),
    )
        .into_response())
}

pub(super) async fn revoke(
    State(state): State<SharedState>,
    admin: Admin,
    Path(id): Path<String>,
) -> AdminResult<StatusCode> {
    state
        .write_config(admin.revision, async |tx| -> AdminResult<()> {
            let mut rows = load(tx).await?;
            let pos = rows
                .iter()
                .position(|r| r.client.id == id)
                .ok_or_else(|| AdminError::not_found("授权不存在"))?;
            rows.remove(pos);
            save(tx, &rows).await?;
            tx.audit(&admin.username, "revoke_mcp_client", &id)
                .await
                .map_err(AdminError::internal)
        })
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

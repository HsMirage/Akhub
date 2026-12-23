//! 备份跨机恢复：分组 Key 必须照常可用（§20.2、§23.5）。

use akhub::app::{AppState, Settings, SharedState};
use akhub::auth::{ClientStyle, Credential, authenticate};
use akhub::domain::{Group, Multiplier, SchedulingWeights};
use akhub::storage::store::ids;
use time::OffsetDateTime;

async fn add_group(state: &SharedState, name: &str) -> String {
    let (key, prefix) = akhub::security::generate_group_key().unwrap();
    let group = Group {
        id: ids::group(),
        name: name.into(),
        key_prefix: prefix,
        key_digest_hex: state.key_digest.digest_hex(&key),
        multiplier_limit: Multiplier::ONE,
        weights: SchedulingWeights::default(),
        queue_capacity: 100,
        max_wait_secs: 60,
        allow_managed_background: false,
        allow_degrade: true,
        downstream_group_id: None,
        downstream_group_name: None,
        enforce_downstream_price: true,
        call_price_limit: None,
        per_call_lowest_price_first: false,
        created_at: OffsetDateTime::now_utc(),
    };
    state.store.insert_group(&group).await.unwrap();
    key.to_string()
}

fn authenticates(state: &SharedState, key: &str) -> bool {
    let config = state.config.current();
    let credential = Credential {
        key: key.to_string(),
        style: ClientStyle::OpenAi,
    };
    authenticate(&config, &state.key_digest, &credential).is_ok()
}

#[tokio::test]
async fn group_keys_survive_a_restore_on_a_machine_with_another_master_key() {
    let source_dir = tempfile::tempdir().unwrap();
    let source = AppState::bootstrap(source_dir.path(), Settings::default())
        .await
        .unwrap();
    let first = add_group(&source, "主力").await;
    let second = add_group(&source, "备用").await;
    source.reload_config().await.unwrap();
    assert!(authenticates(&source, &first) && authenticates(&source, &second));

    let bytes = akhub::security::backup::export_backup(&source.store, &source.cipher, "口令")
        .await
        .unwrap();

    let target_dir = tempfile::tempdir().unwrap();
    let target = AppState::bootstrap(target_dir.path(), Settings::default())
        .await
        .unwrap();
    assert_ne!(
        std::fs::read(source_dir.path().join("master.key")).unwrap(),
        std::fs::read(target_dir.path().join("master.key")).unwrap(),
        "两台机器的主密钥必须不同，测试才有意义"
    );
    let data = akhub::security::backup::decrypt_backup(&bytes, "口令").unwrap();
    target
        .store
        .import_backup(&data, &target.cipher)
        .await
        .expect("两个分组的恢复不能撞唯一约束");
    target.reload_config().await.unwrap();

    assert!(authenticates(&target, &first), "第一个分组的 Key 必须可用");
    assert!(authenticates(&target, &second), "第二个分组的 Key 必须可用");
    assert!(!authenticates(&target, "akh-随便写的"));

    // 恢复后的机器重启一次：pepper 已用本机主密钥密封落库，照常可用。
    drop(target);
    let restarted = AppState::bootstrap(target_dir.path(), Settings::default())
        .await
        .unwrap();
    assert!(authenticates(&restarted, &first));
}

/// 备份文件来自外部：账号 Base URL 指向内网又没开内网访问时，拒绝恢复。
#[tokio::test]
async fn a_backup_pointing_at_metadata_endpoints_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let state = AppState::bootstrap(dir.path(), Settings::default())
        .await
        .unwrap();
    add_group(&state, "主力").await;
    let bytes = akhub::security::backup::export_backup(&state.store, &state.cipher, "pw")
        .await
        .unwrap();
    let mut data = akhub::security::backup::decrypt_backup(&bytes, "pw").unwrap();
    data.accounts.push(serde_json::json!({
        "id": "acc", "name": "坏账号", "base_url": "http://169.254.169.254/latest",
        "allow_private_network": false,
    }));
    let error = akhub::security::backup::validate_restorable(&data)
        .err()
        .unwrap()
        .to_string();
    assert!(error.contains("坏账号"), "{error}");

    // 显式开启内网访问的账号照常放行。
    data.accounts.last_mut().unwrap()["allow_private_network"] = serde_json::json!(true);
    akhub::security::backup::validate_restorable(&data).unwrap();
}

#[tokio::test]
async fn per_call_pricing_fields_round_trip_and_legacy_backups_default_safely() {
    use akhub::domain::{Account, Limits, LogicalModel, MultiplierMode, Protocol};
    use akhub::multiplier::probe::{ModelPriceQuote, PriceBillingMode};
    use akhub::storage::store::AccountModelRow;
    use std::collections::BTreeMap;

    let source_dir = tempfile::tempdir().unwrap();
    let source = AppState::bootstrap(source_dir.path(), Settings::default())
        .await
        .unwrap();
    let (key, prefix) = akhub::security::generate_group_key().unwrap();
    let group = Group {
        id: ids::group(),
        name: "按次分组".into(),
        key_prefix: prefix,
        key_digest_hex: source.key_digest.digest_hex(&key),
        multiplier_limit: Multiplier::ONE,
        weights: SchedulingWeights::default(),
        queue_capacity: 100,
        max_wait_secs: 60,
        allow_managed_background: false,
        allow_degrade: true,
        downstream_group_id: None,
        downstream_group_name: None,
        enforce_downstream_price: true,
        call_price_limit: Some(Multiplier::parse("0.05").unwrap()),
        per_call_lowest_price_first: true,
        created_at: OffsetDateTime::now_utc(),
    };
    source.store.insert_group(&group).await.unwrap();
    let account = Account {
        id: ids::account(),
        group_id: Some(group.id.clone()),
        name: "acc".into(),
        base_url: "https://api.example.com".into(),
        management_url: None,
        preferred_protocol: Protocol::OpenAiChat,
        adaptive_protocol: true,
        media_capabilities: None,
        default_priority: 50,
        calibration: Multiplier::ONE,
        multiplier_mode: MultiplierMode::Manual,
        manual_multiplier: Multiplier::ONE,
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
    };
    source.store.insert_account(&account).await.unwrap();
    let lm = LogicalModel {
        id: ids::logical_model(),
        group_id: group.id.clone(),
        name: "img-pro".into(),
        enabled: true,
        call_price_limit: Some(Multiplier::parse("0.08").unwrap()),
        created_at: OffsetDateTime::now_utc(),
    };
    source.store.insert_logical_model(&lm).await.unwrap();
    source
        .store
        .upsert_account_model(
            &account.id,
            &AccountModelRow {
                upstream_model: "img-pro".into(),
                public_name: "img-pro".into(),
                selected: true,
                excluded: false,
                missing: false,
                upstream_call_price: Some(Multiplier::parse("0.03").unwrap()),
                manual_call_price: None,
                manual_token_prices: akhub::multiplier::probe::ManualTokenPrices {
                    input_per_mtok: Some(Multiplier::parse("0.8").unwrap()),
                    output_per_mtok: Some(Multiplier::parse("3.2").unwrap()),
                    cache_read_per_mtok: Some(Multiplier::parse("0.02").unwrap()),
                    cache_write_per_mtok: Some(Multiplier::parse("1.0").unwrap()),
                },
                media_capabilities: None,
                upstream_price: ModelPriceQuote {
                    billing_mode: PriceBillingMode::Video,
                    currency: Some("USD".into()),
                    call_price: Some(Multiplier::parse("0.03").unwrap()),
                    call_price_tiers: BTreeMap::from([
                        ("1k".into(), Multiplier::parse("0.02").unwrap()),
                        ("4k".into(), Multiplier::parse("0.06").unwrap()),
                    ]),
                    video_per_sec: Some(Multiplier::parse("0.15").unwrap()),
                    video_price_tiers: BTreeMap::from([(
                        "1080p".into(),
                        Multiplier::parse("0.30").unwrap(),
                    )]),
                    ..Default::default()
                },
                discovered_at: 1,
            },
        )
        .await
        .unwrap();

    let bytes = akhub::security::backup::export_backup(&source.store, &source.cipher, "pw")
        .await
        .unwrap();
    let data = akhub::security::backup::decrypt_backup(&bytes, "pw").unwrap();

    let dst_dir = tempfile::tempdir().unwrap();
    let dst = AppState::bootstrap(dst_dir.path(), Settings::default())
        .await
        .unwrap();
    dst.store.import_backup(&data, &dst.cipher).await.unwrap();

    let g = dst.store.list_groups().await.unwrap().pop().unwrap();
    assert_eq!(g.call_price_limit, Some(Multiplier::parse("0.05").unwrap()));
    assert!(g.per_call_lowest_price_first);
    let restored_lm = dst
        .store
        .list_logical_models()
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(
        restored_lm.call_price_limit,
        Some(Multiplier::parse("0.08").unwrap())
    );
    let restored_am = dst
        .store
        .list_account_models(&account.id)
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(
        restored_am.upstream_price.call_price_tiers.get("4k"),
        Some(&Multiplier::parse("0.06").unwrap())
    );
    assert_eq!(
        restored_am.upstream_price.video_per_sec,
        Some(Multiplier::parse("0.15").unwrap())
    );
    assert_eq!(
        restored_am.upstream_price.video_price_tiers.get("1080p"),
        Some(&Multiplier::parse("0.30").unwrap())
    );
    assert_eq!(
        restored_am.manual_token_prices.input_per_mtok,
        Some(Multiplier::parse("0.8").unwrap())
    );
    assert_eq!(
        restored_am.manual_token_prices.output_per_mtok,
        Some(Multiplier::parse("3.2").unwrap())
    );
    assert_eq!(
        restored_am.manual_token_prices.cache_read_per_mtok,
        Some(Multiplier::parse("0.02").unwrap())
    );
    assert_eq!(
        restored_am.manual_token_prices.cache_write_per_mtok,
        Some(Multiplier::parse("1.0").unwrap())
    );

    // 模拟旧版备份去掉新字段，恢复时应回退到安全默认值。
    let mut legacy = data;
    for g in &mut legacy.groups {
        if let Some(obj) = g.as_object_mut() {
            obj.remove("call_price_limit");
            obj.remove("per_call_lowest_price_first");
        }
    }
    for m in &mut legacy.logical_models {
        if let Some(obj) = m.as_object_mut() {
            obj.remove("call_price_limit");
        }
    }
    for am in &mut legacy.account_models {
        if let Some(obj) = am.as_object_mut() {
            obj.remove("upstream_call_price_tiers");
            obj.remove("upstream_video_price");
            obj.remove("upstream_video_price_tiers");
        }
    }
    dst.store.import_backup(&legacy, &dst.cipher).await.unwrap();
    let lg = dst.store.list_groups().await.unwrap().pop().unwrap();
    assert_eq!(lg.call_price_limit, None);
    assert!(!lg.per_call_lowest_price_first);
    let llm = dst
        .store
        .list_logical_models()
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(llm.call_price_limit, None);
    let lam = dst
        .store
        .list_account_models(&account.id)
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert!(lam.upstream_price.call_price_tiers.is_empty());
    assert_eq!(lam.upstream_price.video_per_sec, None);
    assert!(lam.upstream_price.video_price_tiers.is_empty());
}

#[tokio::test]
async fn sub2api_site_alias_urls_roundtrip_legacy_default_and_reject_invalid() {
    let src_dir = tempfile::tempdir().unwrap();
    let src = AppState::bootstrap(src_dir.path(), Settings::default())
        .await
        .unwrap();
    add_group(&src, "主力").await;
    let sealed_rt = src.cipher.seal(b"rt_alias_test").unwrap();
    let aliases = akhub::storage::config::normalize_sub2api_aliases(
        "https://panel.example.com",
        &[
            "HTTPS://API-Edge.Example.NET/v1/".to_string(),
            "https://panel.example.com".to_string(), // 与主站点相同，归一化时自动去重移除
            "https://proxy.example.org/Proxy/v1/v1".to_string(), // 仅入口剥离一次 -> /Proxy/v1，后续存储与备份不得二次剥离
        ],
    );
    let mut tx = src.store.begin_config().await.unwrap();
    tx.upsert_sub2api_site(
        "https://panel.example.com",
        &sealed_rt,
        None,
        None,
        Some(&aliases),
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();

    let exported = akhub::security::backup::export_backup(&src.store, &src.cipher, "pw-alias")
        .await
        .unwrap();
    let data = akhub::security::backup::decrypt_backup(&exported, "pw-alias").unwrap();
    akhub::security::backup::validate_restorable(&data).unwrap();

    let dst_dir = tempfile::tempdir().unwrap();
    let dst = AppState::bootstrap(dst_dir.path(), Settings::default())
        .await
        .unwrap();
    dst.store.import_backup(&data, &dst.cipher).await.unwrap();
    let restored = dst
        .store
        .sub2api_site("https://panel.example.com")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        restored.alias_urls,
        vec![
            "https://api-edge.example.net".to_string(),
            "https://proxy.example.org/Proxy/v1".to_string(),
        ]
    );

    // 旧版备份缺少 alias_urls 字段时应安全默认为空列表。
    let mut legacy = data.clone();
    for s in &mut legacy.sub2api_sites {
        if let Some(obj) = s.as_object_mut() {
            obj.remove("alias_urls");
        }
    }
    akhub::security::backup::validate_restorable(&legacy).unwrap();
    dst.store.import_backup(&legacy, &dst.cipher).await.unwrap();
    let restored_legacy = dst
        .store
        .sub2api_site("https://panel.example.com")
        .await
        .unwrap()
        .unwrap();
    assert!(restored_legacy.alias_urls.is_empty());

    // 非法协议的关联域名必须在恢复前被拦截。
    let mut tampered = data;
    tampered.sub2api_sites[0]["alias_urls"] = serde_json::json!(["ftp://bad.example.com"]);
    let err = akhub::security::backup::validate_restorable(&tampered)
        .unwrap_err()
        .to_string();
    assert!(err.contains("关联域名"), "unexpected error: {err}");
}

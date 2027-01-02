-- Akhub 数据库结构。所有语句必须幂等：启动时无条件执行一次。
-- 时间统一使用 Unix 秒（INTEGER），倍率统一使用放大 10^6 倍的定点整数（§20.3）。

CREATE TABLE IF NOT EXISTS admin_users (
    id             TEXT PRIMARY KEY,
    username       TEXT NOT NULL UNIQUE,
    password_hash  TEXT NOT NULL,
    created_at     INTEGER NOT NULL,
    updated_at     INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS app_settings (
    key        TEXT PRIMARY KEY,
    value      TEXT NOT NULL,
    updated_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS groups (
    id                TEXT PRIMARY KEY,
    name              TEXT NOT NULL UNIQUE,
    key_prefix        TEXT NOT NULL,
    key_digest_hex    TEXT NOT NULL UNIQUE,
    multiplier_limit  INTEGER NOT NULL,
    weight_multiplier INTEGER NOT NULL,
    weight_reliability INTEGER NOT NULL,
    weight_first_token INTEGER NOT NULL,
    weight_throughput INTEGER NOT NULL,
    -- 缓存命中率维度（§9.4）。与其它四项一样，五项之和必须是 100。
    weight_cache_hit  INTEGER NOT NULL DEFAULT 0,
    queue_capacity    INTEGER NOT NULL,
    -- 层内全忙时最多等多久（秒）；0 表示跟随请求总超时（§6.3、§13.6）。
    max_wait_secs     INTEGER NOT NULL DEFAULT 60,
    allow_degrade     INTEGER NOT NULL,
    -- 上游不支持原生后台时，是否允许网关托管后台任务（第二期 §29.1）。默认关。
    allow_managed_background INTEGER NOT NULL DEFAULT 0,
    -- 下游 Sub2API 分组绑定与价格门控开关（v33）。
    downstream_group_id      INTEGER,
    downstream_group_name    TEXT,
    enforce_downstream_price INTEGER NOT NULL DEFAULT 1,
    -- 独立按次单价上限与同层严格最低价优先开关（v35）。
    call_price_limit            INTEGER,
    per_call_lowest_price_first INTEGER NOT NULL DEFAULT 0,
    created_at        INTEGER NOT NULL
);

-- group_id 为 NULL 表示"未分配"：账号建好了、还没决定放进哪个分组。
-- 未分配账号可以配置凭据、模型目录与倍率，但没有调度目标、不参与任何调度；
-- 在界面上把它分配给某个分组时才按对外名把模型一起迁过去（§4.2.3）。
CREATE TABLE IF NOT EXISTS upstream_accounts (
    id                    TEXT PRIMARY KEY,
    -- 删除分组时账号回到"未分配"而不是被一起删掉：账号的凭据、模型目录与
    -- 倍率配置都是管理员的心血，分组只是它被放进的调度空间（§4.2.3）。
    group_id              TEXT REFERENCES groups(id) ON DELETE SET NULL,
    name                  TEXT NOT NULL,
    base_url              TEXT NOT NULL,
    preferred_protocol    TEXT NOT NULL,
    adaptive_protocol     INTEGER NOT NULL,
    -- 账号级媒体端点能力 JSON 数组（NULL = 传统协议族推测规则）。
    media_capabilities    TEXT,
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
    -- 分组备用账号标记：1 表示日常不参与调度，仅当同分组正常账号全部不可用时接管。
    is_backup             INTEGER NOT NULL DEFAULT 0,
    -- 模型自动同步开关（§16.2）。打开后忽略选择集，全量托管上游模型。
    auto_sync             INTEGER NOT NULL DEFAULT 0,
    -- 账号级"隐藏原始模型"开关。打开后只暴露设置了"下游模型名"的模型；
    -- 没有设置下游模型名的模型不会对下游开放（§16.4 修订）。
    hide_original         INTEGER NOT NULL DEFAULT 0,
    -- 上一次自动同步完成的时间；下一次同步时刻在此基础上加间隔与抖动。
    model_synced_at       INTEGER,
    created_at            INTEGER NOT NULL
    -- 表级 UNIQUE (group_id, name) 在这里**不能用**：SQLite 把每个 NULL 都当成
    -- 互不相等，所以它拦不住"同一分组内重名"。那件事交给下面的部分唯一索引。
);

CREATE INDEX IF NOT EXISTS idx_accounts_group ON upstream_accounts(group_id);

-- 同组内账号名唯一（§4.2）。WHERE 子句把未分配账号排除在唯一性之外：
-- 未分配是暂存区，允许两个账号都叫同一个名字，等分配进分组时再判冲突；
-- 一旦有了分组，同名就是真实的写错，交给数据库拦下——管理端的
-- `ensure_account_name_free` 只负责给出可读的报错，不负责兜底正确性。
CREATE UNIQUE INDEX IF NOT EXISTS idx_accounts_group_name
    ON upstream_accounts(group_id, name) WHERE group_id IS NOT NULL;

-- 仅为管理站与 API 分开的账号保存覆盖值，账号删除时自动清理。
CREATE TABLE IF NOT EXISTS account_management_urls (
    account_id TEXT PRIMARY KEY REFERENCES upstream_accounts(id) ON DELETE CASCADE,
    management_url TEXT NOT NULL CHECK(length(trim(management_url)) > 0)
);

-- 账号级的加密凭据（推理用的 Key 在下面的 Key 池里）。与账号一一对应，
-- 独立成表以便日志与查询默认不触碰密文。
CREATE TABLE IF NOT EXISTS upstream_secrets (
    account_id    TEXT PRIMARY KEY REFERENCES upstream_accounts(id) ON DELETE CASCADE,
    -- New API 倍率探针的访问令牌，与推理用的 sk-xxx 是两把不同的凭据（§11.2）。
    new_api_token BLOB,
    updated_at    INTEGER NOT NULL
);

-- 账号内 Key 池（§4.2.1）。每把 Key 独立密封、独立启用开关与限额覆盖。
-- 凭据级状态（熔断、额度、RPM/并发）按 credential_digest 归类，不按 id：
-- 改标签或换 nonce 重新密封同一把 Key 时，健康状态必须对得上。
CREATE TABLE IF NOT EXISTS upstream_account_keys (
    id                TEXT PRIMARY KEY,
    account_id        TEXT NOT NULL REFERENCES upstream_accounts(id) ON DELETE CASCADE,
    -- 后台展示用的标签。留空时界面按序号显示。
    label             TEXT NOT NULL DEFAULT '',
    sealed_key        BLOB NOT NULL,
    -- 明文凭据经主密钥 pepper 派生的摘要（hex）。绝不用于鉴权，只用于归类状态。
    credential_digest TEXT NOT NULL,
    -- Key 级限额覆盖，逐项盖住账号默认值；NULL 表示继承账号。
    limit_rpm         INTEGER,
    limit_tpm         INTEGER,
    limit_concurrency INTEGER,
    enabled           INTEGER NOT NULL DEFAULT 1,
    created_at        INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_account_keys ON upstream_account_keys(account_id, created_at);

-- 逻辑模型由账号目录自动调和生成，随最后一个调度目标一起消失（§零之一）。
CREATE TABLE IF NOT EXISTS logical_models (
    id         TEXT PRIMARY KEY,
    group_id   TEXT NOT NULL REFERENCES groups(id) ON DELETE CASCADE,
    name       TEXT NOT NULL,
    enabled    INTEGER NOT NULL,
    -- 模型级独立按次单价上限（v35）；非空时覆盖分组级 call_price_limit。
    call_price_limit INTEGER,
    created_at INTEGER NOT NULL,
    UNIQUE (group_id, name)
);

CREATE TABLE IF NOT EXISTS dispatch_targets (
    id                TEXT PRIMARY KEY,
    logical_model_id  TEXT NOT NULL REFERENCES logical_models(id) ON DELETE CASCADE,
    account_id        TEXT NOT NULL REFERENCES upstream_accounts(id) ON DELETE CASCADE,
    upstream_model    TEXT NOT NULL,
    limit_rpm         INTEGER,
    limit_tpm         INTEGER,
    limit_concurrency INTEGER,
    enabled           INTEGER NOT NULL,
    created_at        INTEGER NOT NULL,
    UNIQUE (logical_model_id, account_id, upstream_model)
);

CREATE INDEX IF NOT EXISTS idx_targets_model ON dispatch_targets(logical_model_id);

-- 按账号的倍率状态（§11.4）。热路径只读内存，这里是重启后的起点。
CREATE TABLE IF NOT EXISTS multiplier_snapshots (
    account_id   TEXT PRIMARY KEY REFERENCES upstream_accounts(id) ON DELETE CASCADE,
    multiplier   INTEGER NOT NULL,
    source       TEXT NOT NULL,
    status       TEXT NOT NULL,
    -- 上游声明的观察时间；与 refreshed_at 不同，后者是 Akhub 自己的拉取时间。
    observed_at  INTEGER,
    refreshed_at INTEGER NOT NULL,
    -- 进入 multiplier_stale 的时刻，宽限期从这里开始计。
    stale_since  INTEGER,
    last_error   TEXT
);

-- 粘性前缀哈希 → 目标（§10.2、§20.1）。只在首次绑定与换号时变化，量很小。
CREATE TABLE IF NOT EXISTS sticky_bindings (
    sticky_key    TEXT PRIMARY KEY,
    group_id      TEXT NOT NULL,
    logical_model TEXT NOT NULL,
    target_id     TEXT NOT NULL,
    -- 绑定的那把 Key（凭据摘要）。粘性绑定绑的是"目标 + Key"：上游的 prompt
    -- cache 按凭据隔离，只绑目标会在账号内换 Key 时把整份前缀缓存作废
    -- （§4.2.1 的不变量 B）。旧快照里为 NULL，下一次使用即补齐。
    credential_digest TEXT,
    bound_at      INTEGER NOT NULL,
    last_used_at  INTEGER NOT NULL,
    -- 最近一次**真正换过目标**的时刻（不是"最近一次被使用"）。迁移冷却用它，
    -- 所以不能在每次成功重绑时刷新：否则迟滞窗口永远走不完（§10.1 修订）。
    -- 旧快照为 NULL，表示"还没迁移过"，下一次使用即补齐。
    migrated_at   INTEGER,
    -- 上次绑定时请求体有多大。上下文被压缩（/compact）会把它砍掉一大截，
    -- 那一刻上游的前缀缓存整段失效，迁移因此不该再受冷却约束（§10.1 修订）。
    context_bytes INTEGER
);

CREATE INDEX IF NOT EXISTS idx_sticky_used ON sticky_bindings(last_used_at);

-- 每个目标的性能 EWMA 快照（§9.3、§20.1）。后台任务每 60 秒批量写一次。
CREATE TABLE IF NOT EXISTS target_perf_snapshot (
    target_id      TEXT NOT NULL,
    protocol       TEXT NOT NULL,
    streaming      INTEGER NOT NULL,
    -- 累计采样条数（展示用）。可信度判据是下面的 weight，不是这个数字。
    samples        INTEGER NOT NULL,
    -- 时间衰减后的样本权重（§9.4 修订）。老库迁移时用 samples 兜底。
    weight          REAL NOT NULL DEFAULT 0,
    -- 带时间衰减的**成功**样本权重（只由成功观测刷新，防止持续失败的目标靠失败样本无限续命性能参照系）。
    perf_weight     REAL NOT NULL DEFAULT 0,
    success_rate       REAL NOT NULL,
    first_token_ms     REAL NOT NULL,
    -- 首字延迟一阶绝对偏差 EWMA（毫秒），用于识别高抖动尾延迟。
    first_token_dev_ms REAL NOT NULL DEFAULT 0,
    total_ms           REAL NOT NULL,
    -- 端到端耗时一阶绝对偏差 EWMA（毫秒），用于非流式尾延迟与稳定性评估。
    total_dev_ms       REAL NOT NULL DEFAULT 0,
    output_tps         REAL NOT NULL,
    -- 缓存命中率的 EWMA（0-1）与「采到过几次命中率」。两个都要存：命中率 0
    -- 是正常取值（冷前缀、不做缓存的站点），不能拿它当「没有数据」。
    cache_hit       REAL NOT NULL DEFAULT 0,
    cache_samples   INTEGER NOT NULL DEFAULT 0,
    -- **真正的**最近一次采样时刻。不能拿 updated_at 代替：它每 60 秒被刷成
    -- 当前时间，会让陈旧目标看起来刚被采样过，时间衰减与探索口粮一起失效。
    last_sample_at  INTEGER NOT NULL DEFAULT 0,
    -- 最近一次成功采样时刻，用于衰减 perf_weight。
    last_success_at INTEGER NOT NULL DEFAULT 0,
    -- 仅由 Rated 观测累积的可靠性权重（NULL 表示历史旧快照尚未分列，0 表示仅有 TimingOnly 样本）。
    rated_weight    REAL,
    -- 最近一次 Rated 采样时刻，用于衰减 rated_weight。
    last_rated_at   INTEGER NOT NULL DEFAULT 0,
    updated_at      INTEGER NOT NULL,
    PRIMARY KEY (target_id, protocol, streaming)
);

-- 独立的测速证据。短流也能更新成功快照，但不会推进速度采样时间。
-- 与同一维度的快照一起写入和清理，缺少本行时不采信 output_tps。
CREATE TABLE IF NOT EXISTS target_speed_evidence (
    target_id     TEXT NOT NULL,
    protocol      TEXT NOT NULL,
    streaming     INTEGER NOT NULL,
    speed_weight  REAL NOT NULL,
    last_speed_at INTEGER NOT NULL,
    PRIMARY KEY (target_id, protocol, streaming),
    FOREIGN KEY (target_id, protocol, streaming)
        REFERENCES target_perf_snapshot(target_id, protocol, streaming) ON DELETE CASCADE
) WITHOUT ROWID;

-- 不含正文的请求元数据（§24.1）。
CREATE TABLE IF NOT EXISTS request_records (
    request_id       TEXT PRIMARY KEY,
    started_at       INTEGER NOT NULL,
    duration_ms      INTEGER NOT NULL,
    protocol         TEXT NOT NULL,
    streaming        INTEGER NOT NULL,
    group_id         TEXT,
    logical_model    TEXT,
    target_id        TEXT,
    account_id       TEXT,
    -- 本次请求最终落在账号内的哪把 Key 上（§4.2.1）。只记内部 ID 与标签，
    -- 绝不记凭据本身（§23.4、§24.1）。
    key_id           TEXT,
    key_label        TEXT,
    upstream_model   TEXT,
    request_bytes    INTEGER NOT NULL,
    upstream_status  INTEGER,
    http_status      INTEGER NOT NULL,
    error_code       TEXT,
    -- 实际使用的上游端点，以及为完成请求丢弃的白名单能力（§6.6、§14.8）。
    endpoint         TEXT,
    degraded         TEXT,
    -- 本次实际使用的有效倍率，以及当时同一逻辑模型内最便宜/最贵的合格目标
    -- 倍率。反事实基准只能在请求发生时记录，事后无法重算（§11.6）。
    effective_multiplier INTEGER,
    cheapest_multiplier  INTEGER,
    dearest_multiplier   INTEGER,
    -- 按次计费模型本次实际使用的有效按次价（基准按次价 × 有效倍率），以及当时同一
    -- 逻辑模型内最便宜/最贵合格按次目标的有效按次价（定点放大 10^6 倍）。
    effective_call_price INTEGER,
    cheapest_call_price  INTEGER,
    dearest_call_price   INTEGER,
    -- 尝试过的目标个数、排队时长与是否命中粘性，用于诊断调度行为。
    attempts         INTEGER NOT NULL,
    queued_ms        INTEGER NOT NULL,
    sticky_hit       INTEGER NOT NULL,
    -- 绑定目标有没有真的被用上（§24.1）：sticky_hit 只说明"找到过绑定"，
    -- 软亲和下它在重抽签之前就置位，会高估粘性。NULL = 没有绑定可谈。
    sticky_kept      INTEGER,
    -- 诊断用的用量与时机：首字延迟、输入/输出 token、当时的配置版本（§6.6）。
    first_token_ms   INTEGER,
    -- 输入 token 一律是**全部**输入（含缓存读写），三个协议同一口径：
    -- OpenAI 的 prompt_tokens / input_tokens 本来就含，Anthropic 的不含、
    -- 由网关补齐（见 gateway::stream::usage_breakdown）。不统一的话成本页
    -- 同一个模型换个协议入口就会差出一截缓存量。
    input_tokens     INTEGER,
    output_tokens    INTEGER,
    config_version   INTEGER,
    -- Token 细分（§11.6）：缓存读写与思考 Token。上游没上报就是 NULL，不估算。
    cache_read_tokens  INTEGER,
    cache_write_tokens INTEGER,
    reasoning_tokens   INTEGER,
    -- 粘性等待与普通排队分开计（§6.6、§24.1）：粘性等待是为了保住前缀缓存，
    -- 与临时容量不足的排队是两个不同的成本，混在一个 queued_ms 里无法诊断。
    sticky_wait_ms   INTEGER,
    -- 缓存新鲜度系数（§10.3 的三档），解释这次为什么愿意等/不愿意等。
    sticky_freshness REAL,
    -- 这次命中的粘性键来自哪一级（chain/session_header/cache_key/stable_prefix）。
    -- 没有它就无法回答"守门到底放行了多少第 2/3 级的请求"——硬粘性与软亲和
    -- 在记录里长得一模一样（§24.1）。
    sticky_origin    TEXT,
    -- 输出速度（token/秒），流式与非流式都算得出（§24.1）。
    output_tps       REAL,
    -- 倍率来源（auto/manual）与本次资格的判定结果（§24.1）。
    multiplier_source TEXT,
    quota_status      TEXT,
    -- 候选过滤原因与最终选中的层（§24.1）。只在诊断时读，不参与调度。
    -- 摘要只存类别词（"能力不支持×1"），具体说明另存一列：事后复盘要能定位到
    -- 哪个账号、哪项能力、哪个端点，但聚合口径仍按摘要算。
    filter_summary   TEXT,
    filter_details   TEXT,
    selected_layer   INTEGER,
    -- 档位重发次数：因为「上游不接受这个思考档位」而在**同一个目标上**重发了
    -- 几次（§14.6）。`attempts` 数的是目标，数不到同一目标内的重发；没有这一列
    -- 就看不出"一次请求打了 4 次上游"（2026-10-15 现场：attempts=1，实际 4 次）。
    effort_retries   INTEGER NOT NULL DEFAULT 0
);

CREATE INDEX IF NOT EXISTS idx_records_started ON request_records(started_at DESC);
CREATE INDEX IF NOT EXISTS idx_records_group ON request_records(group_id, started_at DESC);
CREATE INDEX IF NOT EXISTS idx_records_account_started ON request_records(account_id, started_at DESC);
CREATE INDEX IF NOT EXISTS idx_records_model_started ON request_records(logical_model, started_at DESC);
-- 部分索引：只索引失败与带错误码的行，成功请求零写放大；使概览「最近错误」与
-- 请求页按失败/错误码筛选从全表回表变为 O(log N) 毫秒级命中。
CREATE INDEX IF NOT EXISTS idx_records_errors_started
    ON request_records(started_at DESC)
    WHERE http_status < 200 OR http_status >= 300 OR error_code IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_records_error_code_started
    ON request_records(error_code, started_at DESC)
    WHERE error_code IS NOT NULL;
-- 覆盖索引：概览 24h 统计、小时趋势与耗时样本全走索引，零回表。
CREATE INDEX IF NOT EXISTS idx_records_started_summary
    ON request_records(started_at DESC, http_status, error_code, duration_ms);
-- 按目标筛选请求明细直接按 started_at 倒序命中，消除临时 B-Tree 排序。
CREATE INDEX IF NOT EXISTS idx_records_target_started
    ON request_records(target_id, started_at DESC);
-- 按账号 + 逻辑模型查询近期用量与校准统计。
CREATE INDEX IF NOT EXISTS idx_records_account_model_started
    ON request_records(account_id, logical_model, started_at DESC);

-- 每次上游尝试的明细（§6.6）：换了几个目标、各自用了哪个端点、耗时多久、
-- 为什么失败、这次失败是否计入尝试预算。与请求记录按 request_id 关联。
CREATE TABLE IF NOT EXISTS request_attempts (
    request_id  TEXT NOT NULL,
    seq         INTEGER NOT NULL,
    target_id   TEXT,
    account_id  TEXT,
    -- 这次尝试用哪把 Key。多 Key 之后"换了几个目标"已经不足以解释
    -- "为什么换了三次才通"（§4.2.1、§6.6）。
    key_id      TEXT,
    key_label   TEXT,
    upstream_model TEXT,
    endpoint    TEXT,
    started_at  INTEGER NOT NULL,
    duration_ms INTEGER NOT NULL,
    -- ok / failed / missing_endpoint / opaque_rejection / content_filtered /
    -- effort_exhausted / effort_retry；
    -- error_code 是网关错误码（失败时）。
    outcome     TEXT NOT NULL,
    error_code  TEXT,
    -- 这一次尝试真正从上游拿到的状态码。网关自己判定的失败（翻译不了、
    -- multipart 改不了名）没有上游状态码，是 NULL——两者必须能分开，
    -- 否则"上游拒绝"与"网关拒绝"在事后长得一模一样（2026-10-15 现场）。
    upstream_status INTEGER,
    -- 这一次尝试实际发出去的思考档位；NULL = 不指定档位（§14.6）。
    effort      TEXT,
    counts_against_budget INTEGER NOT NULL,
    PRIMARY KEY (request_id, seq)
);

-- Responses 状态链（§15.1、§15.2）。网关 ID → 上游 ID 的定位映射是必存的
-- 最小集；可重放正文（加密）只在 store 未显式关闭且保留期大于 0 时保存。
CREATE TABLE IF NOT EXISTS response_states (
    gateway_id     TEXT PRIMARY KEY,
    -- 响应所属分组。查询、删除与引用都必须先过这道门（§26.8）。
    group_id       TEXT NOT NULL,
    logical_model  TEXT NOT NULL,
    account_id     TEXT,
    target_id      TEXT,
    -- 创建这条响应时用的那把 Key（§4.2.1、§15.1）。上游的 resp_xxx 是
    -- 凭据隔离的资源，生命周期代理与链式续写都必须回到同一把 Key。
    key_id         TEXT,
    endpoint       TEXT,
    upstream_id    TEXT,
    -- 加密的可重放正文：输入项、输出项与工具项的 JSON（§15.2）。
    sealed_body    BLOB,
    -- 生成这次响应的入口协议，重建输入时按它解析正文。
    protocol       TEXT,
    created_at     INTEGER NOT NULL,
    expires_at     INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_states_expiry ON response_states(expires_at);

-- 异步生图任务的定位记录（§14.9）。客户端轮询时手里拿的是**上游**的任务 ID，
-- 必须回到当初接单的那个账号去问——别的账号根本不知道这个任务。这里只存定位
-- 信息，不存任务结果：结果留在上游，过期后按"任务不存在"处理。
--
-- 主键是 (group_id, account_id, task_id)，不是单独的 task_id：上游签发的任务 ID
-- 只在**上游站点**内唯一，而多个分组完全可以指向同一个上游站点。按 task_id 单列
-- 做主键时，后下单的分组会覆盖先下单分组的定位行，先方轮询就变成永久 404——
-- 任务还在上游跑，客户端多半会重新下单，真金白银重复扣费（§14.9、§23.4）。
CREATE TABLE IF NOT EXISTS image_tasks (
    task_id        TEXT NOT NULL,
    group_id       TEXT NOT NULL,
    account_id     TEXT NOT NULL,
    target_id      TEXT,
    upstream_model TEXT,
    -- 下单那一刻用的那把 Key 的凭据摘要（§4.2.1 的不变量 A）。上游的任务按
    -- 凭据隔离：换一把 Key 去问同一个任务 ID，它只会当作不存在。
    key_digest     TEXT,
    created_at     INTEGER NOT NULL,
    expires_at     INTEGER NOT NULL,
    PRIMARY KEY (group_id, account_id, task_id)
);

CREATE INDEX IF NOT EXISTS idx_image_tasks_expiry ON image_tasks(expires_at);
CREATE INDEX IF NOT EXISTS idx_image_tasks_group_task ON image_tasks(group_id, task_id, created_at DESC);

-- 统一上游异步/有状态资源定位表（v30）：视频、文件、批处理、Gemini Operations/Files/CachedContents
-- 等所有"下单由上游签发 ID、后续轮询/下载/取消必须回到同一账号与同一把 Key"的接口共用此表。
CREATE TABLE IF NOT EXISTS upstream_resources (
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
);

CREATE INDEX IF NOT EXISTS idx_upstream_resources_expires ON upstream_resources(expires_at);
CREATE INDEX IF NOT EXISTS idx_upstream_resources_group_kind_created
    ON upstream_resources(group_id, kind, created_at DESC);

-- 账号级模型选择集（§16.2）。主键是上游真名：两个不同的上游名可以经别名
-- 归并到同一个对外名，它们各自占一行，选择后成为同一逻辑模型的两个目标。
CREATE TABLE IF NOT EXISTS account_models (
    account_id   TEXT NOT NULL REFERENCES upstream_accounts(id) ON DELETE CASCADE,
    -- 上游真名（规范化后，保留大小写）。
    upstream_model TEXT NOT NULL,
    -- 对外名：别名应用后的名字，也是逻辑模型名；未设置别名时等于上游真名。
    public_name  TEXT NOT NULL,
    -- 选择集成员。排除过的模型保留记录但 selected = 0（§16.2）。
    selected     INTEGER NOT NULL,
    -- 管理员**亲手停用过**这一行：只在"启用 → 停用"时置 1，重新启用时清零。
    -- 与"从没碰过"（selected = 0 且 excluded = 0）必须分开：前者界面显示
    -- "你停用过"，后者在账号被分配进分组时还能按同组已有模型默认勾选（§16.2）。
    excluded     INTEGER NOT NULL DEFAULT 0,
    -- 上游列表里已经消失但仍在选择集内：停止新请求，重新出现自动解除（§16.5）。
    missing      INTEGER NOT NULL DEFAULT 0,
    -- 上游接口（Sub2API /v1/models 或 New API /api/pricing）返回的按次基准价（定点 10^6）。
    upstream_call_price INTEGER,
    -- 管理员手动填写的按次基准价覆盖（定点 10^6）；非空时优先于 upstream_call_price。
    manual_call_price   INTEGER,
    -- 模型级媒体端点能力覆盖（JSON 数组）；非空时优先于账号级 media_capabilities。
    media_capabilities  TEXT,
    -- 上游模型基准价格快照（v33，供与下游 Sub2API 售价逐维对比；Token 单价为每百万 Token 定点 10^6）。
    upstream_billing_mode      TEXT,
    upstream_price_currency    TEXT,
    upstream_input_price       INTEGER,
    upstream_output_price      INTEGER,
    upstream_cache_read_price  INTEGER,
    upstream_cache_write_price INTEGER,
    -- 多档位按次单价与视频按秒基准价快照（v35，JSON 对象：档位名 -> 10^6 定点字符串或整数）。
    upstream_call_price_tiers  TEXT,
    upstream_video_price       INTEGER,
    upstream_video_price_tiers TEXT,
    -- 管理员手动填写的 Token 基准单价覆盖（v36，USD/MTok 定点 10^6，未乘账号有效倍率）。
    manual_input_price         INTEGER,
    manual_output_price        INTEGER,
    manual_cache_read_price    INTEGER,
    manual_cache_write_price   INTEGER,
    discovered_at INTEGER NOT NULL,
    PRIMARY KEY (account_id, upstream_model)
);

-- 校准助手的对账记录（§6.8）。必须按单个模型对账：总用量对账会随模型组合
-- 漂移，同一个账号连续两个月能算出两个不同的系数。
CREATE TABLE IF NOT EXISTS calibration_records (
    id               TEXT PRIMARY KEY,
    account_id       TEXT NOT NULL REFERENCES upstream_accounts(id) ON DELETE CASCADE,
    logical_model    TEXT NOT NULL,
    -- 对账区间（unix 秒）与该区间本账号在该模型上的用量口径。
    period_start     INTEGER NOT NULL,
    period_end       INTEGER NOT NULL,
    gateway_requests INTEGER NOT NULL,
    -- 站点后台报的扣费倍率或账面值，定点整数；反算出的校准系数。
    reported         TEXT NOT NULL,
    calibration      TEXT NOT NULL,
    created_at       INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_calibration_account ON calibration_records(account_id, created_at DESC);

CREATE TABLE IF NOT EXISTS admin_audit_log (
    id         TEXT PRIMARY KEY,
    occurred_at INTEGER NOT NULL,
    actor      TEXT NOT NULL,
    action     TEXT NOT NULL,
    object     TEXT NOT NULL,
    result     TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_audit_time ON admin_audit_log(occurred_at DESC);

-- New API 站点级凭据（§6.4、§11.2）：一个 Base URL 只需配一次访问令牌与
-- 用户 ID，该站点下的账号自动继承；账号自己的凭据优先。
CREATE TABLE IF NOT EXISTS new_api_sites (
    base_url    TEXT PRIMARY KEY,
    user_id     TEXT NOT NULL,
    sealed_token BLOB NOT NULL,
    updated_at  INTEGER NOT NULL
);

-- Sub2API 站点级登录会话凭据：供开启 `model_plaza_require_auth` 的 Sub2API 上游
-- 拉取 `/api/v1/model-plaza`，并通过 `POST /api/v1/auth/refresh` 自动续期轮换。
-- 同一管理地址只需配一次，该站点下的所有账号共享；令牌全部经主密钥密封落库。
CREATE TABLE IF NOT EXISTS sub2api_sites (
    base_url             TEXT PRIMARY KEY,
    sealed_refresh_token BLOB NOT NULL,
    sealed_access_token  BLOB,
    access_expires_at    INTEGER,
    generation           INTEGER NOT NULL DEFAULT 1,
    last_refreshed_at    INTEGER,
    last_error           TEXT,
    alias_urls           TEXT,
    updated_at           INTEGER NOT NULL
);

-- 网关托管的后台任务（计划 §29.1）。状态与执行者都落 SQLite：
-- 进程重启后能明确区分"还在跑""跟着上游走""已中断"，绝不停留在 in_progress。
CREATE TABLE IF NOT EXISTS background_tasks (
    id            TEXT PRIMARY KEY,
    group_id      TEXT NOT NULL,
    logical_model TEXT NOT NULL,
    account_id    TEXT,
    target_id     TEXT,
    -- queued / running / completed / incomplete / failed / cancelled / interrupted
    status        TEXT NOT NULL,
    upstream_id   TEXT,
    created_at    INTEGER NOT NULL,
    -- 任务循环每次推进都会更新；重启时用它判断是否为遗留任务。
    heartbeat_at  INTEGER NOT NULL,
    finished_at   INTEGER,
    error_code    TEXT,
    -- 加密的输出正文（可重放历史），与响应状态链同一套密封格式。
    sealed_output BLOB,
    expires_at    INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_background_status ON background_tasks(status, heartbeat_at);
CREATE INDEX IF NOT EXISTS idx_background_expiry ON background_tasks(expires_at);

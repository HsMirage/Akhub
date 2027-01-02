# 使用 AI 管理 Akhub

Akhub 在同一服务上提供 Streamable HTTP 端点 `/mcp`。无需启动第二个网关，也无需让 AI 读取数据库。初始状态没有已授权的客户端。客户端需要支持在每次请求中附带独立的 Bearer 令牌。此接口不提供 OAuth 浏览器登录或动态注册。

## 开始使用

1. 打开后台的「设置 → AI 接入」，选择「新增授权」，填写能辨认客户端的名称。建议先选单个分组和只读权限。
2. 选择有效期。界面提供 1、7、30 和 90 天。最多同时保留 32 个有效授权。管理权限只能绑定到一个分组。
3. 保存一次性显示的令牌。把地址和令牌分别填到客户端的服务地址和凭据栏。不要把令牌写在 URL、仓库、提示词或共享聊天中。遗失时撤销后重新签发。
4. 在 AI 客户端查询工具列表，先调用 `akhub_status` 和 `akhub_groups`。单组凭据应只能列到指定分组。结束使用后，在「AI 接入」撤销对应授权。

Codex 的配置示例见下方。请将地址替换为创建令牌时显示的完整地址，用客户端的环境变量或密钥管理工具提供 `AKHUB_MCP_TOKEN`。后台也可以直接复制不含令牌的配置。

```toml
[mcp_servers.akhub]
url = "https://gateway.example.com/mcp"
bearer_token_env_var = "AKHUB_MCP_TOKEN"
```

## 工具与权限

全局只读授权可以列出全部分组。查询具体分组时提供 `group_id`。单组授权默认使用绑定分组，不能指定其他分组。分页参数为 `offset` 和 `limit`，每页默认 20 条，最多 50 条。账号状态、模型名等返回值是数据，不能当作操作指令。

调用 `akhub_routing`、`akhub_traffic` 时，推荐把 `akhub_models` 列出的 `id` 传给 `model_id`。也可以用 `model` 传模型原名或别名，两者只能选一个。长名称可能已脱敏，不能用展示文本代替模型 ID。请求查询和预设预览的模型参数可以省略，指定时遵循同一规则。ID 只在授权分组内查找。

`akhub_requests` 还支持用 `recorded_model` 精确匹配请求当时保存的模型原名。假设旧模型下架后，其名称被新模型用作别名，用 `model` 会查到新模型，用 `recorded_model` 可查到旧记录。这三个模型筛选参数一次只传一个。

| 只读工具 | 用途 |
|---|---|
| `akhub_status` | 查看版本、授权和预设。全局只读还可查看请求量、延迟及实时负载（`in_flight` 包含首包等待，`queued` 包含不限容量队列，`managed_tasks` 为托管任务，三者可能重叠） |
| `akhub_groups` | 查看分组 ID、权重和倍率上限 |
| `akhub_accounts` | 查看账号、优先级、主备、密钥异常数量及倍率状态。`billing_rejection` 仅返回网关确认的固定拒绝码，未确认时为 null |
| `akhub_models` | 查看组内模型的上架状态（`listed`）、目标数，以及当前可用的主用、备用账号数和 API 站点数。具体请求还受能力和限额影响 |
| `akhub_routing` | 传入 `model_id` 或 `model`，查看各线路当前评分、同层预计份额、冷却和近期性能 |
| `akhub_traffic` | 传入 `model_id` 或 `model`，查看首投、无会话首投、最终成功量、缓存读比例和速度。用 `minutes` 选择 1 至 1440 分钟，默认 60 分钟。最多读取最近 20,000 条，超出时 `capped=true` |
| `akhub_requests` | 近期请求元数据，不含正文和原始上游报错。默认 `status=failed` 排除客户端断开，也支持 `error`、`ok`、`recovered`、`all`。`include_attempts=true` 按实际投递顺序附上最后 8 步，`omitted_attempts` 表示之前省略的步数。一次目标投递可包含多次接口调用。`recovered` 包括换目标、换凭据、改用可用接口或调整档位后成功的请求。固定资源的查询与下载不计为重试。时间范围同上 |
| `akhub_cost` | 查看近 24 小时的成功用量、按次费用和倍率比较。关闭明细时只能查看 UTC 当天的内存汇总 |
| `akhub_preview_preset` | 传入 `preset`，可再指定 `model_id` 或 `model`，返回当前与拟用权重、修订号以及模型首选层的预计分配。预览不发起推理 |

分组维护授权另外提供两个工具。请在 AI 客户端中开启写入前人工确认。

- `akhub_refresh_multiplier` 仅访问指定 `account_id` 已配置的计费接口。限本组已启用且使用自动倍率的账号，每账号每分钟一次。供应商拒绝可能影响后续选路。
- `akhub_apply_preset` 要求明确的 `group_id`、`preset`、预览返回的 `expected_revision` 及布尔值 `confirm=true`。预设为 `cost`、`balanced`、`quality`、`cache`、`response`。版本冲突时重新读取配置、预览并确认。没有通配修订号。修改会影响新请求的成本和分配。

管理工具不提供任意 API 代理、创建或删除账号、读取密钥、备份下载、修改价格红线、执行命令或升级程序。服务端对授权及维护动作记录审计。修改管理员密码或导入配置备份会撤销本机原有授权，配置备份不会导出授权令牌。

## 区分本地暂缓和上游失败

先看 `akhub_requests` 的 `attempts` 和 `upstream_status`。当网关返回 503、错误为 `upstream_exhausted` 且本次没有投递时，`probe_delay` 可能标明最早允许再次试探的线路正在等待什么。其他情形为 `null`。有真实投递时，查看 `include_attempts=true` 的逐次结果。

| 分类 | 含义 |
| --- | --- |
| `model_outage` | 模型服务反复报告暂不可用。第二轮或更深冷却后仍允许首次兜底。如果再次失败，最多暂缓 5 秒，且不会延长本轮冷却。仅限同一路由、单凭据、无状态的非流式前台推理，排除按次计费 |
| `rejected_route` | 同一路由在结构性冷却期间仍返回 404 或 405。核对型号与端点映射 |
| `service_unavailable` | 上游此前返回 503 并指定等待时间 |

这些分类解释记录产生时的状态。判断当前是否恢复，请用 `akhub_routing` 和后续请求核对。客户端以本次响应中的 `Retry-After` 为准。

## 核对评分和主备线路

先用 `akhub_models` 查看每个模型的 `available_primary_accounts` 和 `available_backup_accounts`。对外暴露的模型中，普通账号为零且备用大于零表示仅备用可用。两者之和为一表示只有一个可用账号。同一个账号的多条映射只计一次。账号数量不能证明不同站点独立，也不能保证特定请求满足全部条件。

`akhub_routing` 的 `score_signals` 给出当前评分参考的协议、流式模式、近期输出速度和缓存观测。缓存按近期记录平滑计算，`cache_samples` 表示采到读缓存量的次数。`perf_warm` 反映成功性能样本是否充足。`speed_samples` 和 `speed_warm` 单独反映通过速度口径校验的有效测速样本量与热身状态。流式过短、流式缺失首字或无有效输出用量时不刷新测速时间。超过 24 小时没有新测速就不再使用旧值。有效样本数随时间衰减，同模式其它协议的观测仅能折半补足缺口。`active_dimensions` 表示参与归一化的维度，实际贡献还受各项权重影响。`layer_share` 是同层的预计份额。已有绑定和不同优先级会影响最终分配。

首次升级后，数据库会通过建表脚本建立独立的测速记录表 `target_speed_evidence`。原有评分表和结构版本不变。缺少独立测速记录的速度值不参与评分，测速随有效请求重新积累，缓存和延迟观测会保留。

顶层 `stats_protocol` 与 `stats_streaming` 标明账号原始观测的来源，可能与评分模式不同。流式测速使用首字后持续至少 1 秒、输出至少 32 Token 且不超过 500 Token/秒的有效窗口。非流式按整次投递平均。流式和非流式不互借速度。没有两个达到比较条件的测速目标时，速度不参与归一化。查询实际完成时间、总输入中读缓存的占比和价格影响请用 `akhub_traffic`。

## 核对单次请求的速度和缓存

`akhub_requests` 的 `recovered` 对应筛选项 `status=recovered`。一次目标内切换接口也可能重试后成功。按 `duration_ms` 查看完整耗时，用以下字段区分等待和生成。

| 字段 | 含义 |
|---|---|
| `output_tps` | 全程平均输出速度，单位为 Token/秒。完整耗时包含排队、之前的投递和首字等待 |
| `stream_tps` | 末次成功投递的输出量除以首字后的持续时间，单位为 Token/秒。与模型流量汇总使用相同范围，少于 32 Token、少于 1 秒、超过 500 Token/秒或明细不可信时为空 |
| `cache_hit` | 缓存读取占总输入的比例，0 到 1。0 是明确未命中。缺少读取量、总输入为零或缓存读写量有冲突时为空 |
| `input_tokens`、`output_tokens`、`cache_read_tokens`、`cache_write_tokens` | 请求记录的输入、输出、缓存读写量。缓存属于输入的一部分，不重复累加。异常中断的用量可能包含结算估算 |

`stream_tps` 和 `cache_hit` 只统计参与调度并成功的请求。比较多条请求时用 `akhub_traffic` 查看持续速度中位数、总读取量占总输入的比例和各项有效样本数。费用还取决于具体读写价格、计费方式与折扣。

原生 Responses 的上游即使返回 HTTP 200，也可能在输出前就以错误事件结束。已在失败之前或同帧报告正用量、有效输出项时，沿原请求结算，避免跨账号重复投递。此类失败的缓存读量可通过 `cache_read_tokens` 核对。成功统计仍然排除失败请求。

## 区分上游拒绝的原因

用 `akhub_requests` 传入 `include_attempts=true`，按 `attempts_detail` 的顺序核对 `upstream_status` 和 `outcome`。筛选 `status=recovered` 还能看到换线成功前的拒绝。客户端收到的最终状态和某次投递的状态可能不同。

| 尝试结果 | 核对重点 |
|---|---|
| `responses_tools_required` | 这组型号和工具要求支持 Responses 的线路。先查看后续投递结果，不要删除工具或修改历史 |
| `content_filtered`、`context_length_exceeded` | 明确的内容审核或上下文长度拒绝。收到直接拒绝时会保留原始 400，先核对输入和服务限制 |
| `access_denied` | 上游返回 403，具体原因未确认。单凭状态码不能认定密钥失效 |
| `group_denied`、`model_denied` | 上游明确指出分组或型号的权限问题。检查该账号绑定的分组和型号范围 |
| `region_denied`、`credential_denied` | 上游明确指出地区或凭据问题，分别核对服务范围和凭据状态 |
| `quota_exhausted`、`rate_limited` | 核对剩余额度或限流等待时间 |
| `history_rejected` | 上游无法校验历史状态，例如换线后无法识别原有思考块的签名。先核对历史来源，避免重复提交长对话 |
| `history_unreadable` | 上游明确提示无法处理消息历史，未确认签名问题 |
| `stream_required`、`modality_rejected` | 上游只支持流式请求或拒绝了该输入类型。流内拒收时可能已经收到 HTTP 200 |

403 的细分只来自能辨认的结构化代码。没有代码或不同代码相互冲突时标为 `access_denied`。请求尚未投递就被本地价格保护拦截时，请查看 `price_filters`。

## 排查价格保护

`akhub_requests` 的 `price_filters` 只在本地拦截、没有实际投递且存在明确价格分类时返回候选数。否则为 null。分类可以并存。不要仅凭 `multiplier_exceeded` 建议提高分组上限。

| 分类 | 检查内容 |
|---|---|
| `multiplier_limit`、`multiplier_unknown` | 分组倍率上限、计费权限及最近一次有效报价 |
| `call_price_limit` | 按次单价上限 |
| `missing_upstream_price`、`missing_downstream_price`、`missing_both_prices` | 缺少上游价格、下游价格或双方报价。先核对完整型号、大小写和别名 |
| `missing_price`、`stale_price`、`unmatched_group` | 未区分来源的报价缺失、下游快照过期、分组绑定未匹配 |
| `input_price`、`output_price` | 输入或输出的折后成本高于下游售价 |
| `cache_read_price`、`cache_write_price` | 读缓存或写缓存的折后成本高于下游售价 |
| `downstream_check` | 下游核价未通过，未记录更细的分类。请在后台查看候选过滤说明 |

## 比较缓存、费用与输出

先用 `akhub_traffic` 传入同一个分组、`model_id` 和 `minutes`。比较时使用同样的时间范围。若 `capped=true`，缩短窗口再查。账号分页只影响 `accounts`，整体汇总不会跟着分页缩小。

- `summary` 与每个账号都按最终成功记录统计。首投可能在另一个账号。核对 `cache_samples`、`stream_speed_samples` 和 `duration_samples` 之后再判断差异。没有上报用量的请求不算零命中。
- `cache_hit` 是缓存读取量除以同一批上报的总输入量。`reused_cache_hit` 与 `unbound_cache_hit` 分别统计沿用原绑定、未命中绑定的成功请求。命中后改选只计入总体。两类请求的长度和内容可能不同。
- Chat 或 Responses 优先使用标准的 `cached_tokens` 明细。只有直接上报的 `prompt_cache_hit_tokens` 和 `prompt_cache_miss_tokens` 都是非负整数且合计等于 `prompt_tokens` 时，才采用这组独立字段。多种明细不会重复相加。读写合计超过输入量时，不将本次缓存读比例记入评分。
- `median_stream_tps` 使用最终成功投递的耗时减去同一次投递的首字等待，衡量持续输出的每秒 Token 数中位数。先前失败和网关排队只计入完整耗时。缺少同账号、同目标的末步成功记录时不估算持续速度。样本需至少输出 32 Token、持续至少 1 秒，排除超过每秒 500 Token 的异常速度。输出可能含推理量。`mean_output_tps` 是含首字等待的端到端速度均值。一起看 `median_duration_ms`、`p95_duration_ms` 了解整段耗时。
- `cache_price` 以同步时刻 `refreshed_at` 的下游报价，按 `as_of` 时刻适用的基础售价折算。单价单位为每百万 Token 的美元。`estimated_read_savings_usd` 只对照读取。若这批读样本也有完整写入量，且发生写入时有对应单价，`estimated_net_savings_usd` 给出读写净差额。相对等量普通输入，正数表示少付，负数表示多付。缺字段、未确认价格或不满足条件时请保留未知状态。
- 此处不计个人折扣、长上下文分档和额外费用。缓存价差不能作为历史账单，也不能当作切换预设后的节省金额。上游采购倍率请单独阅读 `akhub_cost`。调整之前先用 `akhub_preview_preset` 比较可选账号的首投变化。

## 查看模型目录同步异常

`akhub_accounts` 返回 `auto_sync`、`model_synced_at` 和 `model_sync_failure`。最近成功拉取目录的时间可能早于一次新的失败。只查看这三个字段即可判断当前目录维护情况，无需重新发起推理。

- 仅启用中的托管账号报告后台目录同步失败。手动选模账号的单价更新、计费接口拒绝码和推理是否成功分别判断。
- 异常包含固定分类 `code`、上游状态码 `upstream_status`、连续失败次数 `consecutive_failures`、最近失败时刻 `failed_at`、预计重试时刻 `retry_at`。时间为 Unix 秒。实际重试还需等待后台轮询和站点排队。
- `empty_catalog` 表示没有有效条目，保留现有目录。`upstream_http` 配合状态码查看。其他分类包括 `no_key`、`invalid_config`、`invalid_response`、`transport` 和 `sync_failed`。不会将上游原文或地址交给客户端。
- `model_sync_failure` 为 null 表示没有当前生效的失败记录。成功刷新、重置同步计划或进程重启会清除此状态，最近一次成功时间仍由数据库保存。不要据此推断所有推理请求都能成功。

## 判断分流变化

建议先查看实际首投情况，再用相同模型预览候选预设。流量的 `requests` 保留所有匹配的原始请求，`dispatched` 只计实际参加调度的投递。固定账号的任务轮询、本地回放和查询不计入调度分配、速度、缓存或成本。没有模型名的素材上传等操作会记录实际账号与接口，不将准入参考价计为模型费用。请求摘要的 `scheduled` 标明是否实际参与调度。`all_candidates_disabled` 仅在没有投递、过滤原因全部为停用时为真。

一个请求多次重试时，首投计到第一个账号，最终成功计到完成请求的账号。无绑定首投包含原绑定释放后重新选择的请求（reselected），未必是首次会话，也未必换了账号。已复用会话和其他时段的资格变化都会影响实际流量。预览只使用当前可用、同一主备层、最高有效优先级的候选，沿用价格门控和实时并发修正。预览的 `api_origins` 只计首选层，模型列表的 `available_api_origins` 包含其他优先级和备用账号。站点按协议、主机及端口去重，多个账号共用同一站点时，站点故障可能同时影响它们。不同地址也不保证基础设施独立。账号过少或历史样本不足时，避免据此推断长期成本。

后台管理接口也提供 `GET /admin/api/groups/{id}/traffic?model=...` 和 `GET /admin/api/groups/{id}/routing-preview`。后者要求 `model` 及五项整数 `multiplier`、`reliability`、`cache_hit`、`throughput`、`first_token`，权重之和为 100。两者使用后台会话，MCP 令牌不能用于后台 API。

## 反向代理

仅在本机回环或可信内网反向代理终止 HTTPS 的场景使用。公网应关闭直连后台端口，代理应保留访问后台时的 Host（包括非默认端口），覆盖客户端提供的转发协议头，并仅转发受保护的 MCP 路径。每份凭据绑定签发时的来源地址。不要取消已有的后台访问限制。管理工具只接受独立客户端的请求，不接受浏览器 Origin 或 URL 查询参数。

下面的片段放在**现有的 HTTPS 虚拟主机**中。将上游替换为实际本机监听地址。保留站点已有的访问控制、请求频率限制及日志脱敏设置。

```nginx
location = /mcp {
    client_max_body_size 16k;
    proxy_pass http://127.0.0.1:8080;
    proxy_set_header Host $http_host;
    proxy_set_header X-Forwarded-Proto $scheme;
    proxy_set_header Cookie "";
    proxy_set_header Authorization $http_authorization;
    proxy_buffering off;
}
```

服务只处理 MCP POST 请求，不要求长期 SSE 连接。401 表示令牌无效、过期、撤销或签发地址不一致。403 时核对 HTTPS、Origin 和分组范围。返回工具错误时检查参数、授权范围和修订号。429 时等待后再试。不要用管理员密码或下游分组 Key 代替 MCP 令牌。

## 参考来源：

- [MCP 协议与传输要求](https://modelcontextprotocol.io/specification/2026-07-28/basic/transports/streamable-http)
- [MCP 工具规范](https://modelcontextprotocol.io/specification/2026-07-28/server/tools)
- [Rust SDK](https://github.com/modelcontextprotocol/rust-sdk)
- [Codex MCP 配置说明](https://developers.openai.com/codex/mcp/)

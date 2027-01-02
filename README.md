<p align="center"><img src="desktop/icons/128x128.png" width="76" alt="Akhub 图标"></p>

<h1 align="center">Akhub</h1>

<p align="center"><strong>用一个地址接入多个 AI 服务，按分组控制成本、分配请求和切换故障账号。</strong></p>

<p align="center"><a href="https://github.com/HsMirage/Akhub/releases/latest"><img alt="最新版本" src="https://img.shields.io/github/v/release/HsMirage/Akhub?label=release&amp;color=7065D5"></a> <a href="https://github.com/HsMirage/Akhub/actions/workflows/ci.yml"><img src="https://github.com/HsMirage/Akhub/actions/workflows/ci.yml/badge.svg" alt="持续集成"></a> <a href="LICENSE"><img alt="非商业署名许可" src="https://img.shields.io/badge/license-NC%20Attribution-297D73"></a></p>

<p align="center"><a href="#快速开始">快速开始</a> &nbsp;·&nbsp; <a href="#客户端接入">客户端接入</a> &nbsp;·&nbsp; <a href="#调度规则">调度规则</a> &nbsp;·&nbsp; <a href="deploy/README.md">部署手册</a> &nbsp;·&nbsp; <a href="#english">English</a></p>

Akhub 在 Claude Code、Codex CLI 或其他客户端与模型服务之间转发请求。Chat Completions、Responses、Messages 三种协议可以互转。管理后台和 SQLite 已内置，无需另装数据库或 Redis。

![管理后台概览，展示请求趋势、成功率和上游状态](docs/images/overview.png)

## 快速开始

| 运行环境 | 从这里开始 |
| --- | --- |
| Docker · x86_64 | 按下方步骤启动，数据保存在 Compose 项目的 `akhub-data` 卷中 |
| Linux · x86_64 | 使用[安装脚本](install.sh)或查看 [systemd 部署说明](deploy/README.md) |
| Windows · x86_64 | 从[最新版本](https://github.com/HsMirage/Akhub/releases/latest)下载 `*-setup.exe`，启动后自动打开管理后台 |

当前发行版支持 Linux 和 Windows 的 x86_64 平台。历史 macOS 和 Linux ARM64 安装包已停止更新。

### 用 Docker 启动

准备好 Git 和 Docker Compose，在新目录中运行以下命令。

```bash
git clone https://github.com/HsMirage/Akhub.git
cd Akhub
docker compose up -d
docker compose ps
```

看到 `akhub` 状态为 `healthy` 后，打开 [本机管理后台](http://127.0.0.1:8080/admin)。首次设置管理员密码时，使用启动日志中的一次性口令，或在同一目录读取它。

```bash
docker compose exec akhub cat /data/setup-token
```

Compose 默认只允许本机访问。远程部署请先配置 [HTTPS 反向代理](deploy/README.md)，避免通过明文连接传递密钥。

<details>
<summary>Linux 单文件与 Windows 桌面端</summary>

**Linux**　先查看 [install.sh](install.sh)。脚本会下载对应版本、核验 SHA-256 并安装到 `/usr/local/bin`。下面的命令用本机地址启动。

```bash
curl -fsSL https://raw.githubusercontent.com/HsMirage/Akhub/master/install.sh -o install.sh
sh install.sh
AKHUB_LISTEN=127.0.0.1:8080 akhub
```

需要交给 systemd 管理时，请参照[部署手册](deploy/README.md)使用 `--service`，不要同时启动两份服务。

**Windows**　桌面端使用本机空闲端口，重启后端口可能改变。关闭窗口会同时停止服务。数据位于 `%APPDATA%\com.hsmirage.akhub\data`。安装包未签名，请核实来源。详见[桌面端说明](desktop/README.md)。

</details>

### 接通第一个模型

1. **建分组**。在后台创建分组，保存只完整显示一次的下游 Key。客户端使用这把密钥。
2. **加账号**。填入服务商的 API 地址、上游 Key 和协议，把账号分到刚才的组。留在「未分配」的账号不会接收请求。
3. **启用模型**。进入「模型管理」→「获取上游模型」，选择模型并保存。记下「对外名」，留空时使用上游原名。

<details>
<summary>批量添加密钥、合并模型与撤销删除</summary>

一个账号可以配置多把 Key，粘贴时用换行或逗号分隔。不同上游的模型使用相同对外名时，客户端只看到一个名字，网关自动建立对应的调度目标。

在模型列表勾选多行可批量启用、停用或删除。删除没有二次确认，保存前可用「撤销移除」恢复。记得点右下角的「保存」。

![上游账号与模型管理](docs/images/accounts.png)

</details>

## 客户端接入

同一分组的三个协议共用一把下游 Key。以下示例按本机默认端口填写，Windows 桌面端请换成实际端口。

| 客户端 | 服务地址 | 密钥变量 |
| --- | --- | --- |
| OpenAI SDK / Codex CLI | `OPENAI_BASE_URL=http://127.0.0.1:8080/v1` | `OPENAI_API_KEY` |
| Anthropic SDK / Claude Code | `ANTHROPIC_BASE_URL=http://127.0.0.1:8080` | `ANTHROPIC_AUTH_TOKEN` |

**先查模型目录**。在 Bash 中运行下面的命令，按提示粘贴分组 Key。返回列表应包含刚启用的模型对外名。

```bash
export OPENAI_BASE_URL=http://127.0.0.1:8080/v1
read -rs -p "分组 Key: " OPENAI_API_KEY && echo
export OPENAI_API_KEY
curl -fsS "$OPENAI_BASE_URL/models" -H "Authorization: Bearer $OPENAI_API_KEY"
```

模型列表为空时，先检查账号归属、模型是否保存，以及分组的倍率和价格限制。返回模型名表示目录可见，实际推理还需要一次成功的模型请求。

<details>
<summary>在同一终端接入 Claude Code，或发送一条测试消息</summary>

Claude Code 使用不带 `/v1` 的地址。

```bash
export ANTHROPIC_BASE_URL=http://127.0.0.1:8080
export ANTHROPIC_AUTH_TOKEN="$OPENAI_API_KEY"
```

测试 Chat Completions 时，把 `MODEL_NAME` 换成上一步返回的对外名。此请求可能产生上游费用。

```bash
curl "$OPENAI_BASE_URL/chat/completions" \
  -H "Authorization: Bearer $OPENAI_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"model":"MODEL_NAME","messages":[{"role":"user","content":"hi"}]}'
```

在后台「请求记录」核对选中的账号、模型和完成状态。

</details>

## 调度规则

| 想达到的效果 | 如何配置 |
| --- | --- |
| 多个账号一起承担流量 | 放在同一分组，设置相同优先级和模型对外名 |
| 主账号失效后再启用备用账号 | 分设优先级。高优先级还有合格目标时，即使忙也先在本层排队 |
| 限制高价渠道 | 设定分组倍率上限。需要按下游售价筛选时，再配置 Sub2API 定价同步 |
| 尽量复用上下文 | 保留会话标识。流式响应开始输出有效内容后，网关不会拼接另一个上游的结果 |

<details>
<summary>协议互转、能力降级与思考参数</summary>

### 三个协议入口

`POST /v1/chat/completions`、`POST /v1/messages` 与 `POST /v1/responses`
在协议匹配时优先走原生通路，保留上游的请求格式、流式事件和错误结构。

### 跨协议六方向互转

一个分组里只有 Messages 端点、而客户端说的是 Chat Completions 时，请求照样送得到：
请求先解析成统一的中间格式再发往目标协议，工具调用、思考块、图像输入、结构化输出
与 usage（含缓存读写）在三个协议之间往返。入口与端点协议相同时仍然直通，不付转换代价。

**能力降级是白名单制**：工具、结构化输出、图像/文件、角色语义在目标端点无法表达时
明确返回 400，绝不静默丢弃；只有思考与协议特有的采样参数（`top_k` 等）允许丢，
且仅发生在故障切换里——同一层内先试无损候选，全部失败才轮到降级候选。发生降级的请求
带 `X-Akhub-Degraded` 响应头，记录里也会标出来。

**思考参数按上游模型的契约发射**：4.6 起 Anthropic 把手工预算换成了自适应思考
（`thinking.type = "adaptive"` + `output_config.effort`），4.7 起连旧形状一起拒收，
还收走 `temperature`/`top_p`/`top_k`。网关按**真正要发出去的那个上游模型**判断该发
哪一种：新模型发自适应形状（跨协议时补上 `display: "summarized"`，否则思考文本默认
不回），老模型仍发 `enabled` + `budget_tokens` 并保证预算小于 `max_tokens`；客户端
没表态的档位不会替它猜。逻辑模型名只是别名时也不会把形状发错。

**档位按账号内模型实测的结果发射，且只升不降**：中转站并不都实现同一套自适应契约——
同一个上游站的两个域名，一个收 `low/medium/high/max`，另一个收 `low` 却拒 `medium`。
形状已经发对、却收到同一句“requires adaptive thinking”的 400，说明被拒的是**档位**：
网关把这一档记在（账号，上游模型）上，重发一次时**升到该账号已确认可用的更高档，或者干脆
不指定档位**（把强度交回上游自己的默认）。**绝不发更低的一档**——那等于替客户端降智，
用户会直接感觉到。实测结果带 24 小时有效期，中转站放宽之后自动回到乐观发射。

</details>

<details>
<summary>五项评分、调度视图与会话粘性</summary>

### 严格优先级阶梯 + 层内五维评分

优先级数字相同的目标构成一层：**高层只要还有合格目标就优先使用，层内全忙时在本层排队，
不降层**。"忙"不等于"坏"——想让两个账号自动分担流量，把它们设成同一个优先级。

在「分组 → 调度权重」里选择预设或手动填写，总和须为 100。新建分组和「恢复默认」
使用均衡预设。编辑已有分组时保留已保存的数值，点击保存后才会影响新请求。

| 预设 | 倍率 | 可靠性 | 缓存命中率 | 输出速度 | 首字延迟 |
|---|---:|---:|---:|---:|---:|
| 成本优先 | 50 | 15 | 15 | 10 | 10 |
| 均衡 | 20 | 20 | 20 | 20 | 20 |
| 质量优先 | 10 | 30 | 30 | 15 | 15 |
| 缓存优先 | 15 | 15 | 40 | 15 | 15 |
| 响应优先 | 20 | 30 | 10 | 10 | 30 |

同组、同模型、同一优先级且符合本次请求要求的目标，按评分加权随机选择。
性能指标对近期观测赋予更高权重，未激活的维度不计入加权平均。
首字延迟衡量回答开始前的等待，输出速度衡量生成速度。缺少有效缓存读样本时，
提高缓存权重未必能改变分配。

同层采用 Softmax 将分差换成抽签权重，再加入少量探索机会并考虑并发负载。
高分目标通常更常被选中，低分目标仍有机会获得新样本。没有固定保底流量比例。
调度视图中的层内份额是当前条件下的估计。会话绑定、协议转换、按次最低价优先、
故障切换等都会影响实际占比。核对选路时，应先看请求记录里的首次尝试，再看最终完成账号。

![调度视图](docs/images/targets.png)

### 会话粘性

Responses 状态链 → 显式会话头 → `prompt_cache_key` → 稳定前缀哈希（system prompt +
工具定义，不含用户消息，`/compact` 不断链）。等待预算按请求体体积与缓存新鲜度计算，
带 `Retry-After` 的 429 会在预算内原地等待，而不是立刻换账号丢掉缓存。

已有会话通常会优先复用原账号。普通会话在原目标不再合格、可靠性明显下降、
评分被同层其他目标超过一定幅度等情况下可以迁移，响应链则需优先保证上下文连续。
仅命中项目前缀时仍会重新抽签，原目标得到额外权重。因此即使采用均衡预设，
多个账号的请求量也不一定相等。

</details>

<details>
<summary>故障切换、限流与密钥失效</summary>

### 熔断、限流与故障切换边界

- 60 秒窗口内连续或高比例故障进入指数冷却，冷却后只放行一个半开试运行请求。
- **401（以及正文明确说凭据无效的 403）只停那一把 Key**，账号内其他 Key 继续服务；403 还大量
  用于表达"分组被停用 / 权限不足 / WAF 拦截"，这类响应不构成凭据失效。429 记在"账号 + 模型"
  上；**多 Key 账号还会同时记在用的那把 Key 上**——上游限流可能是按凭据计的，而池里每把 Key
  是独立额度，只记目标会让一把 Key 的限流连累其他 Key。单 Key 账号里 Key 与账号是同一个调度
  单位，只记目标一次。RPM / TPM / 最大并发按账号默认、目标可覆盖。
- **失效判定不会自锁**：要连续两次确认才硬停，硬停约 10 分钟后自动放行一次自证；一次真实成功、
  后台「测试连接」通过或手动点那一行的「清除失效标记」都会立刻解除。
- 廉价失败（连接失败、明确的 4xx）不计入任何次数上限；流式响应在第一个有语义的事件
  之前仍可切换，之后**禁止拼接第二个上游**；慢请求与总超时不重放。

</details>

<details>
<summary>模型同步、倍率与下游定价</summary>

### 模型发现、别名与自动倍率

账号模型页可以拉取上游模型列表、手动补充、逐行启用停用、把不同上游的同一个模型归并成
一个对外名，也可以交给自动同步全量托管。倍率支持手动填写，或由 Sub2API / New API 探针
周期刷新。刷新失败时按上次报价和上限之间的余量决定是否还能短期调度。上游明确拒绝全部可用凭据时立即暂停。

「上游账号」里的「自动同步失败」可以筛出最近一次后台拉取模型目录未成功的托管账号。
点击错误提示可查看最近成功时间、连续失败次数和预计重试时间。空目录或拉取失败会保留原有目录。
核实配置后可以在模型管理中点击「立即同步」。同步成功后清除提示。计费倍率、目录同步和实际推理状态分开判断。

如果上游将模型 API 与管理站点分开部署，在「上游账号」中填写两个地址。

- **API 地址**用于模型目录、连接测试和推理调用。
- **管理地址**用于分组、令牌归属、倍率探测和站点定价。留空或清空后跟随 API 地址。
  New API 的站点凭据按管理地址匹配，账号自填的访问令牌优先。只填写服务商可信的管理站点。
- **公开模型广场回退**：Sub2API 子域广场不可用时，会自动回退尝试主域 `/api/v1/model-plaza`（跳过 IP 与多级公共后缀根域，并照常执行 DNS/SSRF 校验）。

### 下游 Sub2API 定价门控与分工边界

Akhub 聚焦于 **API 协议转发、实时调度与实时价格止损**；上游选品比价、新模型定价、上游余额提醒与管理令牌/Key 生命周期建议由外部控制面负责。

开启下游 Sub2API 定价同步后（管理接口 `GET/PUT /admin/api/downstream-pricing`、`POST /admin/api/downstream-pricing/refresh`），Akhub 会定期读取下游分组倍率与模型价格（默认公开 `/api/v1/model-plaza`，配置加密保存的管理员令牌后走 `/api/v1/admin/model-plaza` 以覆盖专属分组），并在调度热路径与模型列表中执行双重门控：

1. 保留分组手动 `multiplier_limit` 作为绝对红线；
2. 对命中下游分组（支持 `downstream_group_id`、`downstream_group_name` 或按分组名自动匹配）的账号：
   - 非按次/图片模型：`上游有效倍率 > 下游分组生效倍率` 时立即停止调用；
   - 按次/图片及 Token 模型：当上下游均具备同口径价格时，按折算 USD 绝对单价（成本向上取整、售价向下取整）逐维对比，高于下游售价立即停止调用，捕获“低倍率但基准价虚高”的倒挂渠道。

</details>

<details>
<summary>管理后台与请求记录</summary>

### AI 接入和分流预览

在「设置 → AI 接入」签发可撤销的 MCP 令牌，默认只读。AI 可以核对分组、账号、线路评分、真实流量与成本。需要修改预设或刷新倍率时，单独为一个分组授予维护权限。接入方式与代理配置见 [MCP 使用指南](deploy/MCP.md)。

编辑分组时展开「预览账号分流」，选择模型和近 1、6 或 24 小时。先看成功请求的缓存读占比、持续输出速度和完成耗时，再看没有命中会话绑定的真实首投、当前预计比例和调整后的预计比例。预览不写配置，不发送推理请求。

缓存按有效上报的读取量除以总输入量。未上报的请求不记作零命中。沿用原绑定与没有命中绑定的成功调用分列，命中后改选的请求只进入整体统计。输入长度、重复内容和会话复用都会影响缓存。价格齐全时，用当前下游普通输入和缓存读取的每百万 Token 单价之差，乘以观测到的读取量再除以一百万。价差为正表示少付，负数表示读取更贵。当同批样本也有完整的写入用量和对应单价，另计读写合计价差。参考值不含长上下文分档和用户折扣，不能代表改权重后能节省的金额。

同组只读工具 `akhub_traffic` 与管理接口 `GET /admin/api/groups/{id}/traffic` 使用相同口径。响应的 `summary` 统计整个窗口内符合条件的结果，`accounts` 按最终成功账号列出体验指标，同时单列首次投递次数。最多读取最近两万条。MCP 的账号分页不截断汇总。按次计费、价格过期或缺少有效读量时，`cache_price` 为空。

- `median_stream_tps` 为最后一次成功投递中首段有效内容到结束的速度中位数，单位为 Token/秒。网关排队、切换账号和重试接口的时间只计入完整耗时。末次明细不匹配或不全时不估算持续速度。只统计生成至少 32 Token、持续至少 1 秒的流，排除每秒超过 500 Token 的异常样本。输出量可能包含推理。原始 `mean_output_tps` 按完整请求时间计算，包含等待首字。
- `median_duration_ms` 和 `p95_duration_ms` 为整段耗时的中位数和第 95 百分位。通过 `cache_samples`、`stream_speed_samples` 和 `duration_samples` 核对覆盖量。不同账号的请求长度可能不同，避免仅凭一个指标切换。
- `cache_price.estimated_read_savings_usd` 是按当下基础售价重计的缓存读取价差。`cache_price.estimated_net_savings_usd` 另计写入的价差。两者都使用当前下游售价，缺失时请保留未知状态。这些数字不是平台采购成本或历史账单。

### 内嵌管理后台

React + TypeScript 写的单页后台在编译期嵌进二进制，不需要单独部署前端：
概览指标与请求趋势、分组与下游 Key、上游账号与模型目录、只读调度视图、请求记录
（只存元数据，可按分组、上下游模型、目标 ID、账号、状态码和错误码筛选）、每日收支、成本视图、系统设置与配置备份。

概览中的「主要失败」按分组、模型、HTTP 状态码和错误码汇总，点击可查看对应记录。
流式响应即使已返回 200，后续中断也不会计为成功。客户端断开单列，重试后成功可独立筛选。
请求记录按时间、耗时或状态码对全部结果排序，再分页显示。流式请求的最后一次尝试记录完整耗时和结束原因，仍保留上游返回的 HTTP 状态。导出当前页会包含 UTC 时间、首次投递账号、尝试次数和会话绑定结果。

**每日收支** 按北京时间选择自然日，展开分组查看每个模型的销售额、上游成本、毛利和毛利率。在「设置 → 下游定价门控」保存 Sub2API 地址和有统计读取权限的管理员令牌即可查询，无需开启价格拦截。未明确绑定分组 ID 时，令牌还需能读取完整分组名单（含已停用分组）。无法确认名称唯一时，成本单独显示，暂不计入毛利。

- 销售额取 Sub2API 的实际扣费金额（`actual_cost`），按其发给 Akhub 的模型名统计。它表示用量扣费，不能直接当作现金回款。
- 上游成本取 Akhub 当天开始并成功调度的请求。按次、图片和视频沿用平台记账单位，按实际发给上游的张数、时长和档位估算。按量使用当时的有效倍率和单价，分别计算普通输入、输出及缓存读写。
- 新请求随明细保存成本。没有成本快照时，仅对能核实原目标和计价方式的记录显示「参考成本」。按次请求采用当时记录的单价，按量请求使用当时的倍率和当前报价。旧图片请求缺少张数时，标为待核对。
- 向量和重排请求只上报输入 Token 时，按输入量计价。聊天请求缺少输出用量时保留为待核对。新请求会区分搜索次数与 Token。旧版重排记录没有保存输入单位，缺少成本快照时只计入能确认的按次成本，不估算 Token 成本。
- 毛利为销售额减上游成本，毛利率为毛利除以销售额。两边按分组和模型汇总，不逐笔匹配。缺价、缺记录或两边笔数不同的行只显示已知金额，整日毛利只合计可核算的分组。跨日结算、直连渠道和请求记录清理均可能造成差异。关闭请求明细保存后，新增调用不保存成本。

成本页支持近 24 小时和本月（从 UTC 月初零点起）。关闭明细保存后，仅统计当日内存中的成功请求。只有用量完整时才用 Token 计算倍率模型的账号占比，缺少用量、混合计费或按次计费时使用成功请求数。

每笔请求只对照当时可用的最低报价。按次价和倍率分别统计，没有最低报价的记录不参与节省比例。倍率按请求数加权，实际账单还会受输入、输出与缓存用量影响。

![请求记录](docs/images/requests.png)

</details>

## 接口与配置

<details>
<summary>支持的接口与流式响应</summary>

| 接口 | 说明 |
|---|---|
| `POST /v1/chat/completions` | Chat Completions，普通与 SSE |
| `POST /v1/messages` | Anthropic Messages，普通与 SSE |
| `POST /v1/messages/count_tokens` | Token 计数，原生转发 |
| `POST /v1/responses` | Responses，含状态链、`previous_response_id` 续链 |
| `POST /v1/responses/compact` · `/input_tokens` | 原生转发，上游没有该路由时明确返回不支持 |
| `GET /v1/responses/{id}` · `DELETE` · `/cancel` · `/input_items` | 有原生映射就转发，没有则回放或明确拒绝 |
| `POST /v1/images/generations` · `/v1/images/edits` · `/v1/images/variations` | 仅原生转发到 OpenAI 兼容上游，不做跨协议转换；multipart 原样透传，`stream: true` 的 SSE 逐字节转发 |
| `POST /v1/images/generations/async` · `/edits/async` · `GET /v1/images/tasks/{id}` | 异步生图下单与轮询：轮询按定位表回到接单账号与下单那把 Key（定位记录保留 24 小时，按分组隔离），原生转发 |
| `GET /v1/models` · `GET /v1/models/{model}` | 双形状模型目录 |
| `GET /health/live` · `/health/ready` · `/health/version` | 运维探针，无需凭据。进入关闭流程后就绪检查返回 503 |
| `GET /admin/api/system/activity` | 管理员会话可读的即时负载，包括网关在途、排队和托管任务数 |

升级前打开「版本与更新」查看实时负载。网关从收到请求开始计数，包含等待首包、流式输出等阶段。排队数可能与在途请求或托管任务重叠，不能直接相加。页面只显示采样时的情况，升级期间仍可能有新请求到达。

停机时，HTTP 请求、已接单的托管任务和客户端断开后仍在收集用量的流共用同一个关闭宽限期。若容器先被强制终止，长请求仍可能中断。重启后，未完成的托管任务会显示 `gateway_restart`，程序不会自动重新投递。

未知的顶层字段会原样带给原生协议的上游，只有跨协议时才明确拒绝。

使用 `previous_response_id` 续聊时，网关优先将请求交给原账号。转到其他线路需要完整可重放的历史。设置 `store: false`、关闭正文保留、历史不完整或状态超过 8 MiB 上限时，原生续聊仍取决于原上游是否保留该响应，不能在其他线路补出缺失的内容。

回答达到输出上限（`max_output_tokens`）时，已保存的文字可以用于续聊。若这一轮含工具调用，即使单个调用已经完成且参数完整，也不跨线路重建整轮。排队中、尚在生成、失败、被过滤或已取消的响应也不跨线路重建。其他情况下仍拒绝重放未完成或参数残缺的工具调用。

早期版本保存的多轮记录可能只有最后一轮。缺少网关完整历史标记的记录只能在原账号、原凭据上原生续聊。无法原生续聊时，客户端会收到 `response_state_expired`，应另开会话并重新提供必要上下文。

托管任务完成后，可将其公开的 `bg_akh_*` ID 用作 `previous_response_id` 继续对话。删除托管任务也会清理对应的内部响应。网关托管的后台任务需要本地保存结果。禁止保存时，网关在投递前拒绝本地托管请求，可改用同步调用。支持原生后台的账号仍遵循上游自身的后台任务与数据保留规则。

查询或取消托管任务时，返回 `500` 可能是状态读写失败。请保留原任务 ID 并重新查询。遇到 `upstream_timeout`、`gateway_restart` 或 `task_result_failed` 时应先核对用量，直接重新提交可能重复计费。已截断的回答会保留 `incomplete` 和截断原因。

模型目录按鉴权头返回对应格式。`Authorization` 使用 OpenAI 格式，`x-api-key` 使用 Anthropic 格式。

</details>

<details>
<summary>环境变量和命令行参数</summary>

| 变量 | 默认值 | 说明 |
|---|---|---|
| `AKHUB_LISTEN` | `0.0.0.0:8080` | 监听地址。默认所有网卡；只给本机用时设 `127.0.0.1:8080` |
| `AKHUB_DATA_DIR` | `./data` | SQLite、主密钥与临时文件所在目录 |
| `AKHUB_MASTER_KEY` | 无 | 32 字节 hex 或 base64；设置后优先于数据目录中的密钥文件 |
| `AKHUB_REQUEST_TIMEOUT_SECS` | `600` | 普通请求总超时；推理流只限制排队到开始输出。图片任务仍受总时长限制 |
| `AKHUB_STREAM_IDLE_TIMEOUT_SECS` | `180` | 推理流开始后连续未收到数据的等待上限；收到数据后重新计时 |
| `AKHUB_MAX_REQUEST_BYTES` | `67108864` | 单请求体上限，超过返回 413 |
| `AKHUB_SHUTDOWN_GRACE_SECS` | `180` | 关闭时供在途请求、托管任务和流式结算共用的等待时间 |
| `AKHUB_MULTIPLIER_REFRESH_SECS` | `300` | 自动倍率刷新间隔，各账号叠加 0–25% 抖动 |
| `AKHUB_RETENTION_DAYS` | `30` | 请求元数据保留天数，0 表示不新增历史明细 |
| `AKHUB_RESPONSE_STATE_DAYS` | `30` | Responses 正文保留天数。设为 0 不再保存新正文，只保留 24 小时原生响应定位映射 |
| `AKHUB_MODEL_SYNC_SECS` | `1800` | 模型自动同步间隔，各账号叠加 ±10% 抖动 |
| `AKHUB_UPDATE_DISABLED` | 无 | 设为 `1` 关闭版本检查 |
| `AKHUB_UPDATE_API` | GitHub API | 自建镜像或离线环境可指向另一个 Release 接口 |
| `AKHUB_DEPLOY` | 自动判定 | `binary` / `docker` / `source`，用于纠正部署形态判断 |
| `AKHUB_ALLOW_RESTART` | 无 | 设为 `1` 声明"二进制可替换、退出后会被拉起"：开放后台一键升级与"重启服务"。官方 systemd 单元与容器入口都已设置 |
| `RUST_LOG` | `akhub=info,warn` | 日志级别 |

命令行：`akhub --version`、`akhub --healthcheck`、`akhub --update [--version vX.Y.Z]`、
`akhub --help`，都不需要配置文件。

</details>

<details>
<summary>数据保护、超时、用量和探针行为</summary>

- **主密钥丢失后，数据库里的上游 Key 无法恢复。** 备份数据目录时务必包含 `master.key`，
  或改用 `AKHUB_MASTER_KEY` 自行托管。
- **下游 Key 只在创建与重新生成时完整显示一次**，之后只保留 HMAC 摘要与前缀。
- **默认监听 `0.0.0.0:8080`（所有网卡）**，而 Akhub 自身只讲明文 HTTP。只在本机用时设
  `AKHUB_LISTEN=127.0.0.1:8080`；给别的机器用时把它放在 Caddy / Nginx 后面终止 HTTPS
  （见 [deploy/README.md](deploy/README.md) §0 与 §6），不要直接把明文后台暴露到公网。
- **默认阻止访问环回、内网与云元数据地址。** 上游确实在内网时，需要为该账号显式开启
  「允许内网访问」。
- **Base URL 以 `/v1` 结尾时会被识别为已含版本段**，不会拼出 `/v1/v1/messages`。
  两条**站点级**探针（`/v1/sub2api/billing`、`/api/user/self/groups`）不吃这条规则：它们挂在
  站点根上，末尾的 `/v1` 会在探测前去掉（`https://host/v1` → `https://host/api/user/self/groups`）。
  探测失败的提示里会带上实际请求的完整地址，方便分辨"上游没这个接口"与"Base URL 填得不对"。
- **普通请求的正文不落日志**，请求记录只保存元数据。
- **持续输出的推理流没有十分钟总时长上限**：文本、思考和工具参数可继续传输。
  流开始之前仍受「普通请求 / 流开始超时」约束；开始后改用「流式空闲超时」，
  默认连续 180 秒未收到数据才结束本轮，并返回 `upstream_timeout`，不换上游重放。
  同协议透传的心跳也属于收到的数据；跨协议时被丢弃的心跳不会延长下游等待。
  客户端、前置网关与反向代理仍可能有自己的超时限制。图片任务与托管后台任务仍限制总时长。
- **用量未知不等于没有输出**：Anthropic 开场的 `output_tokens: 0/1` 不计为实际输出。
  未收到后续输出用量时，请求记录保留已知输入，输出为 `null`，界面显示“未知”；
  中断请求另标“未完成统计”。真实上报的最终 0 仍显示 0，不根据文本长度估算 Token。
  这项修正只作用于新请求，不猜测或重写已有历史用量。
- **不做下游计费、多租户与跨分组调度。** 分组是调度的硬边界。
- **新库不能被旧二进制打开**：数据目录里的结构版本比当前二进制新时会拒绝启动并提示升级，
  不会写坏数据。
- **自动倍率的宽限期取决于失败原因和价格余量。** 对一般的临时故障，有效倍率不超过上限的 60% 时通常宽限 60 分钟，
  超过 60% 且不超过 90% 时宽限 15 分钟，更高时立即暂停。系统性探测故障有单独的保护期。
  上游对全部可用凭据明确拒绝计费访问时不适用宽限期，直至成功取得报价。
  New API 的分组接口需要个人设置页生成的访问令牌与用户 ID。
- **Sub2API 计费接口的字段名取自公开文档**（`object` / `version` / `scope` /
  `effective_multiplier` / `observed_at`），已兼容现场 `sub2api.key_billing` 形状；
  接入新站点前建议用它的实际响应核对一次——校验不过时探针只报错，不会退回默认倍率。

</details>

## 部署与维护

> [!IMPORTANT]
> 备份时一起保存 SQLite 数据库和 `master.key`。如果自行设置了 `AKHUB_MASTER_KEY`，请另行妥善保管。丢失主密钥将无法恢复上游凭据。

- **定位数据卷**　Compose 默认会给卷名加上项目名前缀，即 `<项目名>_akhub-data`。可用 `docker volume ls` 核对实际名称。
- **升级**　点击后台左上角的版本号，按当前部署方式查看更新操作。容器内升级前先确认 `/data` 可写且持久化。
- **重启**　容器停止宽限建议至少 200 秒，给正在输出的长请求留出时间。
- **回滚**　先核对数据库结构版本。旧程序遇到更新的数据结构会拒绝启动，详见[部署手册](deploy/README.md)。

<details>
<summary>版本检查、更新方式与后台截图</summary>

- 原生部署可从后台下载并校验更新。旧程序会备份为 `akhub.bak-<时间戳>`，重启后生效。
- 使用受限 systemd 单元时，按面板提示使用 `sudo akhub --update`。
- 容器既可通过持久卷内的程序更新，也可按目标镜像重建。核对实际运行版本和镜像版本，避免重建后回退。
- Windows 请从发行页下载桌面安装包。源码构建参阅[构建说明](docs/BUILD.md)。

服务端将检查结果缓存 30 分钟。设 `AKHUB_UPDATE_DISABLED=1` 可关闭检查。

![版本检查与更新](docs/images/version.png)

</details>

<details>
<summary>开发、测试与构建</summary>

管理后台是独立的 Vite 应用，构建产物在编译期嵌入 Rust 二进制。

```bash
# 只在本机做这一件事：构建前端（改动 web/ 后需要重跑，秒级）
cd web && npm install && npm run build && cd ..
```

**后端不要在本机编译**：`cargo build` / `cargo test` / `cargo clippy` 一律交给 CI
（push 就编译、跑测试、跑 clippy）。本机跑一次完整 `cargo test` 会在 `target/` 里写掉
20 GB 以上，把开发机的磁盘填满。原因、替代做法与产物位置见
**[docs/BUILD.md](docs/BUILD.md)**。

前端热更新开发时，`cd web && npm run dev` 即可，Vite 会把 `/admin/api` 与 `/v1` 代理到
`127.0.0.1:8080`——后端跑在容器或另一台机器上时，改 `vite.config.ts` 里的代理目标即可。
没有前端产物时 `build.rs` 会放一个占位页面，编译不会因此失败，只是 `/admin` 会提示先构建前端。

端到端测试会拉起一个假上游站点和一台完整的 Akhub，覆盖鉴权、模型改写、故障切换、
跨协议矩阵、流式结算、Responses 生命周期、后台 CRUD 与静态资源服务——这些都在 CI 里跑。

正式产物由[发布流程](.github/workflows/release.yml)生成。

</details>

## 许可与来源

本项目以 **Akhub 非商业署名许可**发布，属于源码公开（source-available）而非 OSI 定义的
"开源软件"：非商业使用必须保留署名，商业使用需事先取得书面授权，并明确注明 Akhub、
HsMirage 及源码仓库来源。完整条款见 [LICENSE](LICENSE)，第三方依赖清单见 [NOTICES.md](NOTICES.md)。

协议适配部分为干净实现，行为参考了 New API（AGPL-3.0）、Sub2API（LGPL-3.0）、
AxonHub（Apache-2.0 / LGPL-3.0）与 LiteLLM（MIT），未直接复制其实现代码。

### 贡献与反馈

- **问题与建议**走 [Issues](https://github.com/HsMirage/Akhub/issues)：请附上版本号（后台左上角的版本号，
  或 `akhub --version`）、部署方式与复现步骤，能省掉一轮来回。
- **提交代码前请先开 Issue 沟通**：本项目采用的不是 OSI 开源许可，未经沟通直接合并外部 PR
  会让授权边界变复杂，因此默认不接受直接投递的 PR。
- **安全问题上请不要公开提交**：优先使用 GitHub 仓库的 Security → Advisories →
  「Report a vulnerability」私下报告；该入口不可用时，先开一个不含细节的 Issue 说明希望私下联系。

## English

Akhub routes Chat Completions, Responses and Anthropic Messages across upstream accounts in the same group. It supports protocol translation, priority tiers, session affinity and price limits. The admin console and SQLite storage are built in.

Run `docker compose up -d` from the repository root on x86_64, then open [the admin console](http://127.0.0.1:8080/admin). Retrieve the first-run token with `docker compose exec akhub cat /data/setup-token`. Create a group, assign an upstream account and enable a model.

[Deployment guide](deploy/README.md) · [Windows installer](https://github.com/HsMirage/Akhub/releases/latest) · [Non-commercial attribution license](LICENSE)

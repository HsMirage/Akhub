/**
 * 网关错误码的中文解释。
 *
 * 错误码是排障入口，但新用户看到 `no_eligible_target` 并不知道该改哪里。
 * 这里给每个稳定错误码一句"这是什么 + 通常怎么处理"，界面用 InfoTip 呈现，
 * 原始错误码仍然保留，方便复制给上游或查日志。
 */
export interface ErrorCodeInfo {
  label: string;
  hint: string;
  /** 提示用户是否可以稍后重试。 */
  retryable: boolean;
}

const CODES: Record<string, ErrorCodeInfo> = {
  auth_invalid: {
    label: "下游 Key 无效",
    hint: "客户端使用的分组 Key 不正确或已重置。请核对 Authorization / x-api-key。",
    retryable: false,
  },
  model_not_found: {
    label: "模型不存在",
    hint: "请求的模型名在该分组内没有对应的模型。检查拼写，或到「上游账号 → 模型管理」确认该模型已启用、下游模型名填写正确。",
    retryable: false,
  },
  route_not_found: {
    label: "接口路径不存在",
    hint: "请求的 API 路径不在 Akhub 支持的路由范围内。请核对端点路径与版本前缀（如 /v1 或 /v1beta）。",
    retryable: false,
  },
  resource_not_found: {
    label: "上游资源不存在",
    hint: "任务、视频、文件、批处理或操作 ID 查不到、已过期，或不属于当前分组。请确认使用的是下单返回的资源 ID，且未超过定位记录保留期。",
    retryable: false,
  },
  no_eligible_target: {
    label: "没有可用目标",
    hint: "该模型的所有上游目标都不可用（停用、冷却、额度耗尽或账号异常）。到「调度视图」查看暂停原因，或到账号的「模型管理」启用备用账号。",
    retryable: true,
  },
  multiplier_unknown: {
    label: "倍率未知",
    hint: "计费接口明确拒绝访问或旧倍率已过宽限期。请在「上游账号」查看具体原因，修复后刷新倍率。",
    retryable: false,
  },
  multiplier_exceeded: {
    label: "价格保护拦截",
    hint: "未通过价格检查。请在请求详情中核对候选过滤原因，分别检查倍率、按次上限和上下游价格。",
    retryable: false,
  },
  queue_full: {
    label: "队列已满",
    hint: "目标全忙且队列达到分组容量上限。稍后重试，或到「分组」页调大队列容量。",
    retryable: true,
  },
  queue_timeout: {
    label: "排队超时",
    hint: "在队列里等待超过分组的最长等待时间。可重试，或调大「队列最长等待」。",
    retryable: true,
  },
  request_too_large: {
    label: "请求体过大",
    hint: "请求超过设置的请求体上限。到「设置」页调整，或减小请求体积。",
    retryable: false,
  },
  unsupported_parameter: {
    label: "上游不支持该参数",
    hint: "请求参数无法被任何可用目标表达，Akhub 拒绝伪造结果。可改用上游支持的参数或更换目标。",
    retryable: false,
  },
  upstream_timeout: {
    label: "上游超时",
    hint: "上游在请求总超时时间内没有响应。可重试；若持续出现，检查上游状态或调大超时时间。",
    retryable: true,
  },
  upstream_exhausted: {
    label: "上游重试耗尽",
    hint: "没有渠道完成本次请求。到「请求记录」查看候选过滤原因和每次尝试的上游状态。",
    retryable: true,
  },
  cyber_policy: {
    label: "安全策略拦截",
    hint: "请求内容触发了上游模型的安全/网络安全策略拦截（如 OpenAI Daybreak / cyber_policy 风控，不是协议或网关故障）。请调整表述或排查触发风控的上下文后重试。",
    retryable: false,
  },
  context_length_exceeded: {
    label: "上下文超长",
    hint: "请求输入（含系统提示与历史消息）超过了该模型的上下文窗口上限。请精简历史消息或开启新会话后重试。",
    retryable: false,
  },
  session_unroutable: {
    label: "会话不可路由",
    hint: "当前上游无法继续这段会话。请在客户端开启新会话并补充必要的背景信息，避免反复提交同一份历史。",
    retryable: false,
  },
  content_filtered: {
    label: "内容审核拒绝",
    hint:
      "上游中转站自己的内容审核拒了这份输入（不是参数写错，也不是 Akhub 的判断）。" +
      "Akhub 会先换一个渠道重试一次；仍然被拒才会返回这个错误。" +
      "换一种说法或减少被拦的内容后重试，或把该账号从分组里摘掉。",
    retryable: false,
  },
  upstream_protocol_error: {
    label: "上游协议错误",
    hint: "上游返回了无法解析为声明协议的响应。检查账号的首选协议与 Base URL 是否匹配。",
    retryable: true,
  },
  upstream_access_denied: {
    label: "上游拒绝访问",
    hint: "上游在响应流中明确拒绝访问。请先核对该渠道的模型权限和分组状态，单凭此消息无法认定密钥无效。",
    retryable: true,
  },
  upstream_connection_aborted: {
    label: "上游连接中断",
    hint: "上游未能完整返回回答。若已收到部分内容，请先核对请求记录和用量，避免重复提交。持续出现时请检查网络或上游服务状态。",
    retryable: true,
  },
  missing_endpoint: {
    label: "上游没有该端点",
    hint: "上游不提供请求需要的端点，Akhub 已回退到跨协议转换。如果账号首选协议配置正确，通常不应出现。",
    retryable: false,
  },
  response_state_expired: {
    label: "Responses 状态已过期",
    hint: "续链所需的响应状态超过保留期已被清理。到「设置」页调大 Responses 状态保留天数。",
    retryable: false,
  },
  image_task_not_found: {
    label: "生图任务不存在",
    hint: "任务 ID 查不到、已过期，或不属于当前分组。任务定位记录保留 24 小时；确认轮询用的是下单返回的 id，而不是上游的 task_id。",
    retryable: false,
  },
  rate_limited: {
    label: "触发限流",
    hint: "请求频率、用量或同时处理的请求数达到限制。先核对上游额度与在途请求，按提示等待后再试。",
    retryable: true,
  },
  gateway_restart: {
    label: "网关重启中断",
    hint: "请求进行时 Akhub 进程重启，连接被中断。可重试。",
    retryable: true,
  },
  client_gone: {
    label: "客户端断开",
    hint:
      "下游客户端在流结束前断开了连接（响应头已发送，正文可能只发了一半）。" +
      "这不是上游故障，重试也救不回这次回答；输入/输出 Token 会因此为空——上游还没上报就断了。" +
      "若客户端是 New API / sub2api，它们的日志里会看到同名的 end_reason=client_gone。",
    retryable: true,
  },
  internal_error: {
    label: "网关内部错误",
    hint: "Akhub 自身处理失败。请查看服务端日志；若可复现请携带请求 ID 反馈。",
    retryable: true,
  },
};

/**
 * 全部错误码，按 [CODES] 的书写顺序。
 *
 * 请求记录的筛选下拉直接用它：自由文本 + 等值匹配时，打错一个字会得到一份
 * 空列表，看起来像"这段时间没有失败"——比直接报错危险得多。
 */
export const ERROR_CODES: string[] = Object.keys(CODES);

export function errorCodeInfo(code: string | null | undefined): ErrorCodeInfo | null {
  if (!code) return null;
  return CODES[code] ?? null;
}

export function errorCodeLabel(code: string | null | undefined): string {
  if (!code) return "—";
  return CODES[code]?.label ?? code;
}

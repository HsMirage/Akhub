//! 每日收支只用选中目标的上游报价。将单价随请求带到结算点，避免流式调用中途
//! 调价、换汇率或重新绑定分组改变历史成本。按次记录已包含倍率，不能再乘一次。

use serde_json::Value;

use crate::config::TargetView;
use crate::domain::{Group, Multiplier};
use crate::downstream::{
    RequestPricingHint, Snapshot, convert_cost_to_usd, effective_upstream_billing_mode,
};
use crate::gateway::media::parse_i64_or_string;
use crate::multiplier::probe::PriceBillingMode;
use crate::routing::Candidate;
use crate::storage::store::RequestRecord;
use crate::upstream::Endpoint;

#[derive(Debug, Clone)]
pub struct CostQuote {
    /// 明确绑定的 ID 可直接归账。按名称推断的 ID 仅用于防止名称被其他分组复用。
    pub(crate) group_id: Option<i64>,
    pub(crate) observed_group_id: Option<i64>,
    pub(crate) group_name: String,
    pub(crate) ambiguous_name: bool,
    pub(crate) requested_alias: Option<String>,
    price: Option<Price>,
}

pub(crate) fn group_name(group: &Group) -> &str {
    group
        .downstream_group_name
        .as_deref()
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .unwrap_or(group.name.trim())
}

impl CostQuote {
    pub(crate) fn capture(
        group: &Group,
        snapshot: &Snapshot,
        candidate: &Candidate,
        body: &Value,
        requested_alias: Option<String>,
        non_token_input: bool,
    ) -> Self {
        let ambiguous_name =
            group.downstream_group_id.is_none() && snapshot.name_is_ambiguous(group_name(group));
        let downstream = snapshot.match_group(group).filter(|_| !ambiguous_name);
        Self {
            ambiguous_name,
            group_id: group.downstream_group_id,
            observed_group_id: downstream
                .map(|g| g.id)
                .filter(|id| *id > 0 && group.downstream_group_id.is_none()),
            group_name: downstream
                .map(|g| g.name.as_str())
                .unwrap_or_else(|| group_name(group))
                .to_owned(),
            requested_alias,
            price: Price::for_request(
                &candidate.target,
                candidate.multiplier,
                snapshot.cny_per_usd,
                body,
            )
            .filter(|price| !non_token_input || matches!(price, Price::Call(_))),
        }
    }

    pub(crate) fn cost_nanos(&self, r: &RequestRecord) -> Option<i64> {
        self.price.as_ref()?.cost_nanos(
            1,
            r.input_tokens,
            billable_output(r.endpoint.as_deref(), r.output_tokens),
            r.cache_read_tokens.unwrap_or(0),
            r.cache_write_tokens.unwrap_or(0),
        )
    }
}

/// 只在核算成本时将没有生成输出的向量、重排接口视作零输出。
/// 不改动上游原始用量，不能把对话缺报输出当成免费。
pub(crate) fn billable_output(endpoint: Option<&str>, output: Option<i64>) -> Option<i64> {
    output.or_else(|| {
        let name = endpoint?;
        [
            Endpoint::Embeddings,
            Endpoint::Rerank,
            Endpoint::GeminiEmbedContent,
            Endpoint::GeminiBatchEmbedContents,
        ]
        .into_iter()
        .any(|e| e.as_str() == name)
        .then_some(0)
    })
}

#[derive(Debug, Clone)]
pub(crate) enum Price {
    /// 已按本次请求的图片张数或视频秒数折算，单位为百万分之一美元。
    Call(i64),
    /// 普通输入、输出、缓存读、缓存写，单位为每百万 Token 的百万分之一美元。
    Tokens([Option<Multiplier>; 4]),
}

/// 与媒体适配器接受的字段保持一致。明确传入但无法解析的数量不能按一张计算。
fn image_count(body: &Value) -> Option<i64> {
    let count = body
        .get("n")
        .or_else(|| {
            let config = body
                .get("generationConfig")
                .or_else(|| body.get("generation_config"))?;
            config
                .get("candidateCount")
                .or_else(|| config.get("candidate_count"))
        })
        .or_else(|| {
            let params = body.get("parameters")?;
            params
                .get("sampleCount")
                .or_else(|| params.get("sample_count"))
        });
    match count {
        Some(value) => parse_i64_or_string(Some(value)).filter(|n| *n > 0),
        None => Some(1),
    }
}

impl Price {
    fn for_request(
        target: &TargetView,
        multiplier: Multiplier,
        fx: Multiplier,
        body: &Value,
    ) -> Option<Self> {
        let quote = &target.upstream_price;
        // 与价格门控和成本视图相同，按次、按张、按秒均为 1:1 记账单位。
        // 只有 Token 报价才做币种换算。
        let mode = effective_upstream_billing_mode(target);
        if mode == PriceBillingMode::Token
            || (mode == PriceBillingMode::Unknown
                && target.base_call_price().is_none()
                && !quote.has_any_call_price()
                && !quote.has_any_video_price())
        {
            return Self::tokens(target, multiplier, fx);
        }
        let hint = RequestPricingHint::from_delivery(body);
        if mode != PriceBillingMode::Video
            && let Some((_, call)) = target
                .effective_call_price_for_candidates(multiplier, hint.call_candidates_for(mode))
        {
            let n = if mode == PriceBillingMode::Image {
                image_count(body)?
            } else {
                1
            };
            return Some(Self::Call(call.raw().checked_mul(n)?));
        }
        if mode == PriceBillingMode::Video
            || (mode == PriceBillingMode::Unknown && quote.has_any_video_price())
        {
            let seconds = parse_i64_or_string(
                body.get("seconds")
                    .or_else(|| body.get("duration"))
                    .or_else(|| body.pointer("/parameters/duration"))
                    .or_else(|| body.pointer("/parameters/duration_seconds"))
                    .or_else(|| body.pointer("/parameters/durationSeconds")),
            )
            .filter(|v| *v > 0)?;
            let (_, unit) = target
                .effective_video_price_for_candidates(multiplier, &hint.video_tier_candidates)?;
            return Some(Self::Call(unit.raw().checked_mul(seconds)?));
        }
        Self::tokens(target, multiplier, fx)
    }

    pub(crate) fn tokens(
        target: &TargetView,
        multiplier: Multiplier,
        fx: Multiplier,
    ) -> Option<Self> {
        if !target.has_any_token_price()
            || !matches!(
                effective_upstream_billing_mode(target),
                PriceBillingMode::Token | PriceBillingMode::Unknown
            )
        {
            return None;
        }
        Some(Self::Tokens(
            [
                target.effective_token_input(),
                target.effective_token_output(),
                target.effective_token_cache_read(),
                target.effective_token_cache_write(),
            ]
            .map(|dim| {
                let (base, currency, _) = dim?;
                convert_cost_to_usd(base.mul_ceil(multiplier), currency, fx)
            }),
        ))
    }

    /// 全部输入已含缓存读写，思考也已含在输出中。累加后才舍入到十亿分之一美元。
    pub(crate) fn cost_nanos(
        &self,
        requests: i64,
        input: Option<i64>,
        output: Option<i64>,
        read: i64,
        write: i64,
    ) -> Option<i64> {
        match self {
            Self::Call(price) => price.checked_mul(requests)?.checked_mul(1000),
            Self::Tokens(prices) => {
                let uncached = input?.checked_sub(read)?.checked_sub(write)?;
                let mut total = 0i128;
                for (tokens, price) in [uncached, output?, read, write].into_iter().zip(prices) {
                    if tokens < 0 {
                        return None;
                    }
                    if tokens > 0 {
                        total =
                            total.checked_add(i128::from(tokens) * i128::from((*price)?.raw()))?;
                    }
                }
                i64::try_from(total.checked_add(500)? / 1000).ok()
            }
        }
        .filter(|n| *n >= 0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn output_is_optional_only_for_input_only_endpoints() {
        for name in [
            "embeddings",
            "rerank",
            "gemini_embed_content",
            "gemini_batch_embed_contents",
        ] {
            assert_eq!(billable_output(Some(name), None), Some(0));
            assert_eq!(billable_output(Some(name), Some(7)), Some(7));
        }
        for endpoint in [
            None,
            Some("chat_completions"),
            Some("messages"),
            Some("responses"),
            Some("other"),
        ] {
            assert_eq!(billable_output(endpoint, None), None);
            assert_eq!(billable_output(endpoint, Some(0)), Some(0));
        }
    }

    #[test]
    fn media_units_follow_dispatch_fields() {
        use serde_json::json;
        for body in [
            json!({"n":"3"}),
            json!({"generationConfig":{"candidateCount":3}}),
            json!({"generation_config":{"candidate_count":3}}),
            json!({"parameters":{"sampleCount":3}}),
            json!({"parameters":{"sample_count":3}}),
        ] {
            assert_eq!(image_count(&body), Some(3));
        }
        assert_eq!(image_count(&json!({})), Some(1));
        assert_eq!(image_count(&json!({"n":null})), None);
        assert_eq!(image_count(&json!({"n":-1})), None);
        let imagen = RequestPricingHint::from_delivery(&json!({"parameters":{"imageSize":"2K"}}));
        assert_eq!(imagen.call_tier_candidates, ["2k"]);
        let veo = RequestPricingHint::from_delivery(&json!({"parameters":{"resolution":"1080p"}}));
        assert_eq!(veo.video_tier_candidates, ["1080p"]);
    }

    #[test]
    fn token_costs_count_cache_only_once_and_distinguish_zero_from_missing() {
        let prices =
            Price::Tokens(["1", "4", "0.2", "2"].map(|s| Some(Multiplier::parse(s).unwrap())));
        // 100 输入中普通 50、缓存读 40、缓存写 10，另有 5 个输出。
        assert_eq!(
            prices.cost_nanos(1, Some(100), Some(5), 40, 10),
            Some(98_000)
        );
        assert_eq!(prices.cost_nanos(1, Some(1), Some(5), 40, 10), None);
        assert_eq!(prices.cost_nanos(1, Some(1), None, 0, 0), None);
        let free = Price::Tokens([Some(Multiplier::ZERO), None, None, None]);
        assert_eq!(free.cost_nanos(1, Some(10), Some(0), 0, 0), Some(0));
        assert_eq!(free.cost_nanos(1, Some(10), Some(0), 1, 0), None);
        assert_eq!(free.cost_nanos(1, Some(10), Some(1), 0, 0), None);
        assert_eq!(
            Price::Call(125_000).cost_nanos(3, None, None, 0, 0),
            Some(375_000_000)
        );
    }
}

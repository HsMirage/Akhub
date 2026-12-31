//! 每日收支只用选中目标的上游报价。将单价随请求带到结算点，避免流式调用中途
//! 调价、换汇率或重新绑定分组改变历史成本。按次记录已包含倍率，不能再乘一次。

use serde_json::Value;

use crate::config::TargetView;
use crate::domain::{Group, Multiplier};
use crate::downstream::{RequestPricingHint, Snapshot, convert_cost_to_usd};
use crate::gateway::media::parse_i64_or_string;
use crate::multiplier::probe::PriceBillingMode;
use crate::routing::Candidate;
use crate::storage::store::RequestRecord;

#[derive(Debug, Clone)]
pub struct CostQuote {
    pub(crate) group_id: Option<i64>,
    pub(crate) group_name: String,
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
        hint: &RequestPricingHint,
        body: &Value,
        requested_alias: Option<String>,
    ) -> Self {
        let downstream = snapshot.match_group(group);
        Self {
            group_id: group
                .downstream_group_id
                .or_else(|| downstream.map(|g| g.id).filter(|id| *id > 0)),
            group_name: downstream
                .map(|g| g.name.as_str())
                .unwrap_or_else(|| group_name(group))
                .to_owned(),
            requested_alias,
            price: Price::for_request(
                &candidate.target,
                candidate.multiplier,
                candidate.call_price,
                snapshot.cny_per_usd,
                hint,
                body,
            ),
        }
    }

    pub(crate) fn cost_nanos(&self, r: &RequestRecord) -> Option<i64> {
        self.price.as_ref()?.cost_nanos(
            1,
            r.input_tokens,
            r.output_tokens,
            r.cache_read_tokens.unwrap_or(0),
            r.cache_write_tokens.unwrap_or(0),
        )
    }
}

#[derive(Debug, Clone)]
pub(crate) enum Price {
    /// 已按本次请求的图片张数或视频秒数折算，单位为百万分之一美元。
    Call(i64),
    /// 普通输入、输出、缓存读、缓存写，单位为每百万 Token 的百万分之一美元。
    Tokens([Option<Multiplier>; 4]),
}

impl Price {
    fn for_request(
        target: &TargetView,
        multiplier: Multiplier,
        call: Option<Multiplier>,
        fx: Multiplier,
        hint: &RequestPricingHint,
        body: &Value,
    ) -> Option<Self> {
        let quote = &target.upstream_price;
        // 与价格门控和成本视图相同，按次、按张、按秒均为 1:1 记账单位。
        // 只有 Token 报价才做币种换算。
        if let Some(call) = call {
            let n = if quote.billing_mode == PriceBillingMode::Image {
                let count = body
                    .get("n")
                    .or_else(|| body.pointer("/parameters/sampleCount"));
                match count {
                    None => 1,
                    Some(value) => parse_i64_or_string(Some(value)).filter(|v| *v > 0)?,
                }
            } else {
                1
            };
            return Some(Self::Call(call.raw().checked_mul(n)?));
        }
        if quote.billing_mode == PriceBillingMode::Video || quote.has_any_video_price() {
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
            || target.upstream_price.billing_mode.is_per_call()
            || target.upstream_price.billing_mode == PriceBillingMode::Video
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

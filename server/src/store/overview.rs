//! Efficient database aggregates for the desktop overview.

use std::collections::BTreeMap;

use chrono::{Local, Months, NaiveDate, TimeZone};
use sqlx::Row;

use crate::{
    model::{ModelTokenUsage, Overview, OverviewMetrics, TokenUsageBucket, TokenUsageGranularity},
    Result,
};

use super::Store;

const MAX_RANGE_BUCKETS: i64 = 60;
const MAX_EXPLICIT_BUCKETS: i64 = 1440;
const MINUTE_MS: i64 = 60_000;
const HOUR_MS: i64 = 60 * MINUTE_MS;
const DAY_MS: i64 = 24 * HOUR_MS;

impl Store {
    pub async fn overview(
        &self,
        start_ms: Option<i64>,
        end_ms: Option<i64>,
        model_hashes: Option<&str>,
        bucket_ms: Option<i64>,
    ) -> Result<Overview> {
        let mut snapshot = self.pool.begin().await?;
        let models = sqlx::query(&format!(
            "SELECT
                COALESCE(NULLIF(model_hash, ''), NULLIF(model_id, ''), '') AS model_hash,
                COALESCE(NULLIF(MAX(display_name), ''), NULLIF(MAX(model_id), ''), '') AS model_name,
                COALESCE(SUM(status = 'completed'), 0) AS successful_calls,
                COALESCE(SUM(status NOT IN ('completed', 'running')), 0) AS failed_calls,
                COALESCE(SUM({fresh_input}), 0) AS input_tokens,
                COALESCE(SUM(COALESCE(cache_read_tokens, 0)), 0) AS cache_read_tokens,
                COALESCE(SUM(COALESCE(cache_write_tokens, 0)), 0) AS cache_write_tokens,
                COALESCE(SUM(COALESCE(output_tokens, 0)), 0) AS output_tokens
             FROM llm_calls
             WHERE (? IS NULL OR created_at_ms >= ?)
               AND (? IS NULL OR created_at_ms < ?)
               AND (? IS NULL OR llm_calls.model_hash IN (SELECT value FROM json_each(?)))
             GROUP BY 1",
            fresh_input = fresh_input_sql(),
        ))
        .bind(start_ms)
        .bind(start_ms)
        .bind(end_ms)
        .bind(end_ms)
        .bind(model_hashes)
        .bind(model_hashes)
        .fetch_all(&mut *snapshot)
        .await?;

        let mut metrics = OverviewMetrics::default();
        let mut model_token_usage = Vec::with_capacity(models.len());
        for row in models {
            let input_tokens = non_negative(row.try_get("input_tokens")?);
            let cache_read_tokens = non_negative(row.try_get("cache_read_tokens")?);
            let cache_write_tokens = non_negative(row.try_get("cache_write_tokens")?);
            let output_tokens = non_negative(row.try_get("output_tokens")?);
            metrics.successful_calls += row.try_get::<i64, _>("successful_calls")?;
            metrics.failed_calls += row.try_get::<i64, _>("failed_calls")?;
            metrics.input_tokens = metrics.input_tokens.saturating_add(input_tokens);
            metrics.cache_read_tokens = metrics.cache_read_tokens.saturating_add(cache_read_tokens);
            metrics.cache_write_tokens = metrics
                .cache_write_tokens
                .saturating_add(cache_write_tokens);
            metrics.output_tokens = metrics.output_tokens.saturating_add(output_tokens);
            model_token_usage.push(ModelTokenUsage {
                model_hash: row.try_get("model_hash")?,
                model_name: row.try_get("model_name")?,
                token_usage: saturating_sum(&[
                    input_tokens,
                    cache_read_tokens,
                    cache_write_tokens,
                    output_tokens,
                ]),
            });
        }
        metrics.llm_calls = metrics.successful_calls + metrics.failed_calls;
        metrics.prompt_tokens = saturating_sum(&[
            metrics.input_tokens,
            metrics.cache_read_tokens,
            metrics.cache_write_tokens,
        ]);
        metrics.token_usage = metrics.prompt_tokens.saturating_add(metrics.output_tokens);
        model_token_usage.sort_by(|left, right| {
            right
                .token_usage
                .cmp(&left.token_usage)
                .then_with(|| left.model_name.cmp(&right.model_name))
                .then_with(|| left.model_hash.cmp(&right.model_hash))
        });

        let (token_usage_granularity, bucket_ms, starts) =
            token_usage_buckets(start_ms, end_ms, bucket_ms);
        let bucket = if bucket_ms == DAY_MS {
            // A civil date is unique even when local midnight is missing or repeated.
            "CAST(strftime('%Y%m%d', created_at_ms / 1000.0, 'unixepoch', 'localtime') AS INTEGER)"
                .to_string()
        } else {
            format!("(created_at_ms / {bucket_ms}) * {bucket_ms}")
        };
        let series_start_ms = starts[0];
        let rows = sqlx::query(&format!(
            "SELECT
                {bucket} AS bucket_key,
                COALESCE(SUM({fresh_input}), 0) AS input_tokens,
                COALESCE(SUM(COALESCE(cache_read_tokens, 0)), 0) AS cache_read_tokens,
                COALESCE(SUM(COALESCE(cache_write_tokens, 0)), 0) AS cache_write_tokens,
                COALESCE(SUM(COALESCE(output_tokens, 0)), 0) AS output_tokens
             FROM llm_calls
             WHERE created_at_ms >= ?
               AND (? IS NULL OR created_at_ms < ?)
               AND (? IS NULL OR model_hash IN (SELECT value FROM json_each(?)))
             GROUP BY bucket_key",
            fresh_input = fresh_input_sql(),
        ))
        .bind(start_ms.unwrap_or(series_start_ms).max(series_start_ms))
        .bind(end_ms)
        .bind(end_ms)
        .bind(model_hashes)
        .bind(model_hashes)
        .fetch_all(&mut *snapshot)
        .await?;
        snapshot.commit().await?;
        let mut recorded = rows
            .into_iter()
            .map(|row| {
                let key: i64 = row.try_get("bucket_key")?;
                Ok((
                    key,
                    TokenUsageBucket {
                        bucket_start_ms: 0,
                        input_tokens: non_negative(row.try_get("input_tokens")?),
                        cache_read_tokens: non_negative(row.try_get("cache_read_tokens")?),
                        cache_write_tokens: non_negative(row.try_get("cache_write_tokens")?),
                        output_tokens: non_negative(row.try_get("output_tokens")?),
                    },
                ))
            })
            .collect::<Result<BTreeMap<_, _>>>()?;
        let token_usage_series = starts
            .into_iter()
            .map(|bucket_start_ms| {
                let key = if bucket_ms == DAY_MS {
                    use chrono::Datelike;
                    Local.timestamp_millis_opt(bucket_start_ms).single().map_or(
                        bucket_start_ms,
                        |date| {
                            i64::from(date.year()) * 10000
                                + i64::from(date.month()) * 100
                                + i64::from(date.day())
                        },
                    )
                } else {
                    bucket_start_ms
                };
                TokenUsageBucket {
                    bucket_start_ms,
                    ..recorded.remove(&key).unwrap_or_default()
                }
            })
            .collect();

        Ok(Overview {
            metrics,
            model_token_usage,
            token_usage_granularity,
            token_usage_series,
        })
    }
}

fn token_usage_buckets(
    start_ms: Option<i64>,
    end_ms: Option<i64>,
    requested_bucket_ms: Option<i64>,
) -> (TokenUsageGranularity, i64, Vec<i64>) {
    if let (Some(start_ms), Some(end_ms)) = (start_ms, end_ms) {
        let duration_ms = end_ms.saturating_sub(start_ms).max(1);
        let explicit_bucket_ms = requested_bucket_ms.filter(|bucket_ms| *bucket_ms >= MINUTE_MS);
        let bucket_ms = explicit_bucket_ms.unwrap_or({
            if duration_ms <= HOUR_MS {
                MINUTE_MS
            } else if duration_ms <= MAX_RANGE_BUCKETS * HOUR_MS {
                HOUR_MS
            } else {
                DAY_MS
            }
        });
        let granularity = if bucket_ms < HOUR_MS {
            TokenUsageGranularity::Minute
        } else if bucket_ms < DAY_MS {
            TokenUsageGranularity::Hour
        } else {
            TokenUsageGranularity::Day
        };
        let max_buckets = if explicit_bucket_ms.is_some() {
            MAX_EXPLICIT_BUCKETS
        } else {
            MAX_RANGE_BUCKETS
        };
        if bucket_ms == DAY_MS {
            let date = |ms| {
                Local
                    .timestamp_millis_opt(ms)
                    .single()
                    .map(|t| t.date_naive())
            };
            if let (Some(first), Some(last)) = (date(start_ms), date(end_ms.saturating_sub(1))) {
                return (
                    granularity,
                    DAY_MS,
                    daily_starts(first.min(last), last, max_buckets as usize),
                );
            }
        }
        let last_bucket_ms = end_ms.saturating_sub(1).div_euclid(bucket_ms) * bucket_ms;
        let first_bucket_ms = start_ms.div_euclid(bucket_ms) * bucket_ms;
        let bucket_count =
            ((last_bucket_ms - first_bucket_ms).div_euclid(bucket_ms) + 1).clamp(1, max_buckets);
        let series_start_ms =
            last_bucket_ms.saturating_sub((bucket_count - 1).saturating_mul(bucket_ms));
        let starts = (0..bucket_count)
            .map(|i| series_start_ms.saturating_add(i.saturating_mul(bucket_ms)))
            .collect();
        return (granularity, bucket_ms, starts);
    }

    let today = Local::now().date_naive();
    (TokenUsageGranularity::Day, DAY_MS, calendar_starts(today))
}

fn calendar_starts(today: NaiveDate) -> Vec<i64> {
    let first = (today - Months::new(12)).succ_opt().unwrap();
    daily_starts(first, today, 366)
}

// Iterate civil dates instead of adding 24 hours across daylight saving changes.
fn daily_starts(first: NaiveDate, last: NaiveDate, limit: usize) -> Vec<i64> {
    let mut starts = std::iter::successors(Some(last), |date| date.pred_opt())
        .take(limit)
        .take_while(|date| *date >= first)
        .filter_map(|date| {
            (0..24).find_map(|hour| {
                Local
                    .from_local_datetime(&date.and_hms_opt(hour, 0, 0)?)
                    .earliest()
                    .map(|time| time.timestamp_millis())
            })
        })
        .collect::<Vec<_>>();
    starts.reverse();
    starts
}

fn fresh_input_sql() -> &'static str {
    "CASE
        WHEN request_type = 'anthropic' THEN MAX(0, COALESCE(input_tokens, 0))
        ELSE MAX(0, COALESCE(input_tokens, 0)
            - COALESCE(cache_read_tokens, 0)
            - COALESCE(cache_write_tokens, 0))
     END"
}

fn non_negative(value: i64) -> i64 {
    value.max(0)
}

fn saturating_sum(values: &[i64]) -> i64 {
    values
        .iter()
        .fold(0_i64, |total, value| total.saturating_add(*value))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn calendar_includes_today_and_leap_day() {
        for (year, count) in [(2024, 366), (2025, 365)] {
            let last = NaiveDate::from_ymd_opt(year, 3, 1).unwrap();
            let starts = calendar_starts(last);
            assert_eq!(starts.len(), count);
            assert_eq!(
                Local
                    .timestamp_millis_opt(*starts.last().unwrap())
                    .unwrap()
                    .date_naive(),
                last
            );
            assert_eq!(
                Local.timestamp_millis_opt(starts[0]).unwrap().date_naive(),
                NaiveDate::from_ymd_opt(year - 1, 3, 2).unwrap()
            );
        }
    }
}

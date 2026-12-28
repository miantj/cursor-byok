import { useEffect, useMemo, useState } from "react";
import { api, type Overview } from "../../shared/api";
import { ContributionCalendarChart } from "./charts/ContributionCalendarChart";
import { DailyTokenUsageChart } from "./charts/DailyTokenUsageChart";
import { HomeMetrics } from "./metrics/HomeMetrics";
import { PageContent } from "../../shell/layout/PageContent";
import type { VirtualPageSection } from "../../shell/layout/VirtualPage";
import { OverviewTimeRangeFilter, type OverviewRangePreset, type QuickPreset } from "./overview/OverviewTimeRangeFilter";
import { PageActions } from "../../shell/PageActions";
import { appStore, useAppStore } from "../../shared/store/appStore";
import { formatDateInput, formatTimeInput, parseDateInput, parseTimeInput } from "../../shared/utils/parseTimeInput";
import { modelProviderName } from "../../shared/utils/modelProvider";
import { claudeIcon, openAiIcon } from "../../shared/ui/icons";
import { message } from "../../shared/ui/message";

type TimeRange = { startMs: number; endMs: number };

const EMPTY_OVERVIEW: Overview = {
  metrics: {
    llm_calls: 0,
    successful_calls: 0,
    failed_calls: 0,
    token_usage: 0,
    prompt_tokens: 0,
    input_tokens: 0,
    cache_read_tokens: 0,
    cache_write_tokens: 0,
    output_tokens: 0,
  },
  model_token_usage: [],
  token_usage_granularity: "day",
  token_usage_series: [],
};

function shiftMonths(date: Date, months: number) {
  const result = new Date(date);
  const day = result.getDate();
  result.setDate(1);
  result.setMonth(result.getMonth() + months);
  const lastDay = new Date(result.getFullYear(), result.getMonth() + 1, 0).getDate();
  result.setDate(Math.min(day, lastDay));
  return result;
}

function contributionCalendarData(overview: Overview) {
  return overview.token_usage_series.map((bucket) => ({
    date: formatDateInput(new Date(bucket.bucket_start_ms)),
    tokens: bucket.input_tokens + bucket.cache_read_tokens + bucket.cache_write_tokens + bucket.output_tokens,
  }));
}

function presetRange(preset: Exclude<OverviewRangePreset, "custom">, now = new Date()): TimeRange {
  const endMs = now.getTime();
  if (preset === "today") {
    const start = new Date(now);
    start.setHours(0, 0, 0, 0);
    return { startMs: start.getTime(), endMs };
  }
  if (preset === "month") {
    return { startMs: shiftMonths(now, -1).getTime(), endMs };
  }
  const duration = preset === "ten-minutes" ? 10 * 60_000
    : preset === "hour" ? 60 * 60_000
    : 7 * 24 * 60 * 60_000;
  return { startMs: now.getTime() - duration, endMs };
}

export function HomePage() {
  const { busy, models } = useAppStore();
  const [preset, setPreset] = useState<OverviewRangePreset>("month");
  const [quick, setQuick] = useState<QuickPreset | null>(null);
  const [customRange, setCustomRange] = useState<TimeRange | null>(null);
  const [customOpen, setCustomOpen] = useState(false);
  const [customStart, setCustomStart] = useState("");
  const [customEnd, setCustomEnd] = useState("");
  const [selectedModels, setSelectedModels] = useState<string[]>([]);
  const [appliedModels, setAppliedModels] = useState<string[]>([]);
  const [calendar, setCalendar] = useState<Overview>(EMPTY_OVERVIEW);
  const [result, setResult] = useState<{ range: TimeRange; data: Overview } | null>(null);
  const [rangeBusy, setRangeBusy] = useState(false);
  const [refreshVersion, setRefreshVersion] = useState(0);
  const selectedRange = useMemo(() => {
    const range = preset === "custom" ? customRange : presetRange(preset);
    return range && { ...range, modelHashes: appliedModels };
  }, [preset, customRange, refreshVersion, appliedModels]);

  useEffect(() => {
    let active = true;
    setCalendar(EMPTY_OVERVIEW);
    void api.overview({ modelHashes: appliedModels }).then((data) => {
      if (active) setCalendar(data);
    }).catch((error: unknown) => {
      if (active) message(error instanceof Error ? error.message : String(error));
    });
    return () => { active = false; };
  }, [appliedModels, refreshVersion]);

  useEffect(() => {
    if (!selectedRange) return;
    let active = true;
    setRangeBusy(true);
    void api.overview(selectedRange).then((data) => {
      if (active) setResult({ range: selectedRange, data });
    }).catch((error: unknown) => {
      if (active) message(error instanceof Error ? error.message : String(error));
    }).finally(() => {
      if (active) setRangeBusy(false);
    });
    return () => { active = false; };
  }, [selectedRange]);

  const filteredOverview = result?.range === selectedRange ? result.data : EMPTY_OVERVIEW;
  const dailyTokenUsage = filteredOverview.token_usage_series.map((bucket) => ({
    bucketStartMs: bucket.bucket_start_ms,
    inputTokens: bucket.input_tokens,
    cacheReadTokens: bucket.cache_read_tokens,
    cacheWriteTokens: bucket.cache_write_tokens,
    outputTokens: bucket.output_tokens,
  }));
  const contribution = contributionCalendarData(calendar);
  const metrics = {
    llmCalls: filteredOverview.metrics.llm_calls,
    successfulCalls: filteredOverview.metrics.successful_calls,
    failedCalls: filteredOverview.metrics.failed_calls,
    tokenUsage: filteredOverview.metrics.token_usage,
    promptTokens: filteredOverview.metrics.prompt_tokens,
    cacheReadTokens: filteredOverview.metrics.cache_read_tokens,
    cacheWriteTokens: filteredOverview.metrics.cache_write_tokens,
    modelTokenUsage: filteredOverview.model_token_usage,
  };
  const openCustom = (open: boolean) => {
    if (!open) {
      setSelectedModels(appliedModels);
      setCustomStart(customRange ? formatTimeInput(new Date(customRange.startMs)) : "");
      setCustomEnd(customRange ? formatTimeInput(new Date(customRange.endMs)) : "");
    } else if (!customStart && !customEnd) {
      const now = new Date();
      setCustomEnd(formatTimeInput(now));
      setCustomStart(formatTimeInput(new Date(now.getTime() - 60 * 60_000)));
    }
    setCustomOpen(open);
  };
  const commitCustomRange = (range: TimeRange, quickPreset: QuickPreset | null = null) => {
    setCustomRange(range);
    setQuick(quickPreset);
    setPreset("custom");
    setCustomOpen(false);
  };
  const applyCustom = () => {
    const startMs = parseTimeInput(customStart);
    const endMs = parseTimeInput(customEnd);
    if (startMs === null || endMs === null || startMs >= endMs) return;
    setAppliedModels(selectedModels);
    commitCustomRange({ startMs, endMs });
  };
  const selectQuick = (durationMs: number) => {
    const end = new Date();
    const start = new Date(end.getTime() - durationMs);
    setCustomStart(formatTimeInput(start));
    setCustomEnd(formatTimeInput(end));
    setAppliedModels(selectedModels);
    commitCustomRange(
      { startMs: start.getTime(), endMs: end.getTime() },
      durationMs === 4 * 60 * 60_000 ? "four-hours" : "twenty-four-hours",
    );
  };
  const applyDates = (startDate: string, endDate: string) => {
    const start = parseDateInput(startDate);
    const end = parseDateInput(endDate);
    if (!start || !end) return;
    const endMs = end.setHours(24, 0, 0, 0);
    if (start.getTime() >= endMs) return;
    setCustomStart(formatTimeInput(start));
    setCustomEnd(formatTimeInput(end));
    setAppliedModels(selectedModels);
    commitCustomRange({ startMs: start.getTime(), endMs });
  };
  const selectPreset = (value: Exclude<OverviewRangePreset, "custom">) => {
    setPreset(value);
    setQuick(null);
    setCustomOpen(false);
    setSelectedModels([]);
    // Preserve the existing empty array identity. Replacing it on every
    // preset click retriggers the full-year calendar request unnecessarily.
    setAppliedModels((current) => current.length === 0 ? current : []);
  };
  const refresh = async () => {
    await appStore.refresh();
    setRefreshVersion((version) => version + 1);
  };
  const iconFor = (type: string) => type === "anthropic" ? claudeIcon : openAiIcon;
  const modelOptions = models.map((model) => ({
    value: model.model_hash,
    label: model.display_name,
    group: modelProviderName(model),
    icon: iconFor(model.type),
  }));
  const sections: VirtualPageSection[] = [
    {
      key: "daily-token-usage",
      estimatedHeight: 240,
      content: <DailyTokenUsageChart
        data={dailyTokenUsage}
        granularity={filteredOverview.token_usage_granularity}
      />,
    },
    {
      key: "metrics",
      estimatedHeight: 176 + metrics.modelTokenUsage.length * 24,
      content: <HomeMetrics
        data={metrics}
        refreshVersion={refreshVersion}
        startDate={selectedRange ? formatDateInput(new Date(selectedRange.startMs)) : ""}
        endDate={selectedRange ? formatDateInput(new Date(selectedRange.endMs - 1)) : ""}
        onDateChange={applyDates}
      />,
    },

    {
      key: "activity",
      estimatedHeight: 106,
      content: <ContributionCalendarChart data={contribution} />,
    },
  ];

  return <>
    <PageActions><OverviewTimeRangeFilter
      value={preset}
      quick={quick}
      customOpen={customOpen}
      customStart={customStart}
      customEnd={customEnd}
      modelOptions={modelOptions}
      selectedModels={selectedModels}
      busy={busy || rangeBusy}
      onSelect={selectPreset}
      onQuickSelect={selectQuick}
      onCustomOpenChange={openCustom}
      onCustomStartChange={setCustomStart}
      onCustomEndChange={setCustomEnd}
      onSelectedModelsChange={setSelectedModels}
      onCustomApply={applyCustom}
      onRefresh={() => void refresh()}
    /></PageActions>
    <PageContent title={t("概览")} sections={sections} />
  </>;
}

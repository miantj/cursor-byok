import { useEffect, useLayoutEffect, useMemo, useRef, useState } from "react";
import type { TokenUsageGranularity } from "../../../shared/api";
import { useTooltip, type TooltipAnchor } from "../../../shared/ui/Tooltip";
import { formatCompactInteger } from "../../../shared/utils/numberFormat";
import styles from "./DailyTokenUsageChart.module.scss";

export type DailyTokenUsage = {
  bucketStartMs: number;
  inputTokens: number;
  cacheReadTokens: number;
  cacheWriteTokens: number;
  outputTokens: number;
};

const seriesColors = {
  input: "#0091ff",
  cacheRead: "#40c463",
  cacheWrite: "#3A62BA",
  output: "#E7B40B",
} as const;
const LEVEL_LINE_COLOR = "#E7B40B";
const EMPTY_BAR_COLOR = "rgba(139, 148, 158, 0.20)";
const CHART_HEIGHT = 200;
const TOP_PADDING = 8;
const AXIS_HEIGHT = 26;
const PLOT_HEIGHT = CHART_HEIGHT - TOP_PADDING - AXIS_HEIGHT;
const MAX_BAR_WIDTH = 18;

function formatDay(value: Date) {
  return `${value.getUTCMonth() + 1}/${value.getUTCDate()}`;
}

function pad(value: number) {
  return String(value).padStart(2, "0");
}

function formatAxisLabel(bucketStartMs: number, granularity: TokenUsageGranularity) {
  const value = new Date(bucketStartMs);
  if (granularity === "minute") return `${pad(value.getHours())}:${pad(value.getMinutes())}`;
  if (granularity === "hour") return `${pad(value.getHours())}:00`;
  const day = value.getUTCDay();
  if (day === 6) return t("周六");
  if (day === 0) return t("周日");
  return formatDay(value);
}

function formatTooltipTime(bucketStartMs: number, granularity: TokenUsageGranularity) {
  const value = new Date(bucketStartMs);
  if (granularity === "day") return formatDay(value);
  const time = `${pad(value.getHours())}:${pad(value.getMinutes())}`;
  return `${value.getMonth() + 1}/${value.getDate()} ${time}`;
}

function totalTokens(day: DailyTokenUsage) {
  return day.inputTokens + day.cacheReadTokens + day.cacheWriteTokens + day.outputTokens;
}

export function DailyTokenUsageChart({
  data,
  granularity,
}: {
  data: DailyTokenUsage[];
  granularity: TokenUsageGranularity;
}) {
  const containerRef = useRef<HTMLDivElement>(null);
  const [width, setWidth] = useState(0);
  const [hoveredIndex, setHoveredIndex] = useState<number | null>(null);
  const { show: showTooltip, hide: hideTooltip } = useTooltip();
  const hideTooltipRef = useRef(hideTooltip);
  hideTooltipRef.current = hideTooltip;

  useLayoutEffect(() => {
    const node = containerRef.current;
    if (!node) return;
    const updateWidth = () => setWidth(Math.floor(node.clientWidth));
    updateWidth();
    const observer = new ResizeObserver(updateWidth);
    observer.observe(node);
    return () => {
      observer.disconnect();
      hideTooltipRef.current();
    };
  }, []);

  useEffect(() => () => hideTooltipRef.current(), []);

  const { axisMaximum, averageLevel } = useMemo(() => {
    const maximum = data.reduce((max, day) => Math.max(max, totalTokens(day)), 0);
    const nonZero = data.map(totalTokens).filter((total) => total !== 0);
    const avg = nonZero.length === 0 ? 0 : nonZero.reduce((sum, total) => sum + total, 0) / nonZero.length;
    return { axisMaximum: Math.max(1, maximum), averageLevel: avg };
  }, [data]);

  const count = data.length;
  const slotWidth = count > 0 && width > 0 ? width / count : 0;
  const barWidth = Math.max(2, Math.min(MAX_BAR_WIDTH, slotWidth * 0.65));
  const avgY = TOP_PADDING + PLOT_HEIGHT - (averageLevel / axisMaximum) * PLOT_HEIGHT;

  const visibleLabels = useMemo(() => {
    if (count === 0 || slotWidth <= 0) return new Set<number>();
    const minSpacing = 42;
    const step = Math.max(1, Math.ceil(minSpacing / slotWidth));
    const indices = new Set<number>();
    for (let index = 0; index < count; index += step) indices.add(index);
    return indices;
  }, [count, slotWidth]);

  const showBucketTooltip = (index: number, element: Element) => {
    const day = data[index];
    if (!day) return;
    const anchor: TooltipAnchor = {
      contextElement: element,
      getBoundingClientRect: () => element.getBoundingClientRect(),
    };
    showTooltip(anchor, undefined, <div className={styles.tooltip}>
      <strong>{formatTooltipTime(day.bucketStartMs, granularity)}</strong>
      <span>{t("总请求")}：{formatCompactInteger(totalTokens(day))}</span>
      <span><i className={styles.dot} style={{ backgroundColor: seriesColors.input }} />{t("输入（非缓存）")}：{formatCompactInteger(day.inputTokens)}</span>
      <span><i className={styles.dot} style={{ backgroundColor: seriesColors.cacheRead }} />{t("缓存输入")}：{formatCompactInteger(day.cacheReadTokens)}</span>
      <span><i className={styles.dot} style={{ backgroundColor: seriesColors.cacheWrite }} />{t("缓存写入")}：{formatCompactInteger(day.cacheWriteTokens)}</span>
      <span><i className={styles.dot} style={{ backgroundColor: seriesColors.output }} />{t("模型输出")}：{formatCompactInteger(day.outputTokens)}</span>
    </div>);
  };

  return (
    <div
      ref={containerRef}
      className={styles.root}
      onMouseLeave={() => {
        setHoveredIndex(null);
        hideTooltip();
      }}
    >
      {width > 0 && count > 0 ? (
        <svg className={styles.svg} width={width} height={CHART_HEIGHT} viewBox={`0 0 ${width} ${CHART_HEIGHT}`}>
          <line
            x1={0}
            y1={TOP_PADDING + PLOT_HEIGHT}
            x2={width}
            y2={TOP_PADDING + PLOT_HEIGHT}
            stroke="rgba(139, 148, 158, 0.32)"
            strokeWidth={1}
          />
          {data.map((day, index) => {
            const total = totalTokens(day);
            const slotX = index * slotWidth;
            const barX = slotX + (slotWidth - barWidth) / 2;
            const baseY = TOP_PADDING + PLOT_HEIGHT;
            const isHovered = hoveredIndex === index;
            const segments = [
              { key: "input", value: day.inputTokens, color: seriesColors.input },
              { key: "cacheRead", value: day.cacheReadTokens, color: seriesColors.cacheRead },
              { key: "cacheWrite", value: day.cacheWriteTokens, color: seriesColors.cacheWrite },
              { key: "output", value: day.outputTokens, color: seriesColors.output },
            ];
            let cursorY = baseY;
            return (
              <g
                key={day.bucketStartMs}
                onMouseEnter={(event) => {
                  setHoveredIndex(index);
                  showBucketTooltip(index, event.currentTarget);
                }}
              >
                <rect
                  x={slotX}
                  y={TOP_PADDING}
                  width={slotWidth}
                  height={PLOT_HEIGHT}
                  fill={isHovered ? "rgba(139, 148, 158, 0.14)" : "transparent"}
                />
                {total === 0 ? (
                  <rect
                    x={barX}
                    y={TOP_PADDING}
                    width={barWidth}
                    height={PLOT_HEIGHT}
                    rx={2}
                    fill={EMPTY_BAR_COLOR}
                  />
                ) : (
                  segments.map((segment) => {
                    if (segment.value <= 0) return null;
                    const rawHeight = Math.max(1, (segment.value / axisMaximum) * PLOT_HEIGHT);
                    const prevY = cursorY;
                    cursorY = Math.max(TOP_PADDING, cursorY - rawHeight);
                    const drawHeight = Math.max(0, prevY - cursorY);
                    if (drawHeight <= 0) return null;
                    return (
                      <rect
                        key={segment.key}
                        x={barX}
                        y={cursorY}
                        width={barWidth}
                        height={drawHeight}
                        fill={segment.color}
                      />
                    );
                  })
                )}
                {visibleLabels.has(index) ? (
                  <text
                    x={slotX + slotWidth / 2}
                    y={TOP_PADDING + PLOT_HEIGHT + 16}
                    textAnchor="middle"
                    className={styles.axisLabel}
                  >
                    {formatAxisLabel(day.bucketStartMs, granularity)}
                  </text>
                ) : null}
              </g>
            );
          })}
          {hoveredIndex !== null && averageLevel > 0 ? (
            <g pointerEvents="none">
              <line
                x1={0}
                y1={avgY}
                x2={width}
                y2={avgY}
                stroke={LEVEL_LINE_COLOR}
                strokeWidth={2}
                strokeDasharray="4 4"
              />
              <text x={8} y={Math.max(TOP_PADDING + 12, avgY - 6)} className={styles.avgLabel}>
                {t("平均")}
              </text>
            </g>
          ) : null}
        </svg>
      ) : null}
    </div>
  );
}

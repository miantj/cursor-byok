import { useLayoutEffect, useMemo, useRef, useState, type MouseEvent } from "react";
import type { Locale } from "../../../i18n/runtime";
import { useI18n } from "../../../i18n/store";
import { useTooltip, type TooltipAnchor } from "../../../shared/ui/Tooltip";
import styles from "./ContributionCalendarChart.module.scss";

export type ContributionDay = {
  date: string;
  tokens: number;
};

type ContributionCalendarChartProps = {
  data: ContributionDay[];
};

type CalendarCell = ContributionDay & {
  column: number;
  row: number;
  level: number;
};

type RenderedCell = CalendarCell & {
  x: number;
  y: number;
  width: number;
  height: number;
};

type AxisLabel = {
  key: string;
  text: string;
  left: number;
};

const levelColors = [
  "rgba(139, 148, 158, 0.20)",
  "#9be9a8",
  "#40c463",
  "#30a14e",
  "#216e39",
];
const DAY_IN_MS = 24 * 60 * 60 * 1000;
const CALENDAR_CONFIG = {
  cellAspectRatio: 0.9,
  cellGap: 3,
  rowCount: 7,
  axisLabelGap: 8,
  axisLabelWidth: 28,
} as const;

function parseDate(date: string) {
  return new Date(`${date}T00:00:00Z`);
}

function mondayIndex(date: Date) {
  return (date.getUTCDay() + 6) % 7;
}

function cellOffset(index: number, cellSize: number) {
  return index * (cellSize + CALENDAR_CONFIG.cellGap);
}

function buildCalendarLayout(data: ContributionDay[], locale: Locale) {
  if (data.length === 0) return null;

  const monthFormatter = new Intl.DateTimeFormat(locale, { month: "short", timeZone: "UTC" });
  const maximum = Math.max(1, ...data.map(({ tokens }) => tokens));
  const firstDate = parseDate(data[0].date);
  const calendarStart = new Date(firstDate.getTime() - mondayIndex(firstDate) * DAY_IN_MS);
  const cells: CalendarCell[] = data.map((day) => {
    const date = parseDate(day.date);
    const daysFromStart = Math.round((date.getTime() - calendarStart.getTime()) / DAY_IN_MS);
    const level = day.tokens === 0 ? 0 : Math.max(1, Math.ceil((day.tokens / maximum) * 4));
    return { ...day, column: Math.floor(daysFromStart / 7), row: mondayIndex(date), level };
  });
  const columnCount = cells.at(-1)!.column + 1;
  const monthTicks = cells.reduce<Array<{ key: string; text: string; column: number }>>((ticks, cell) => {
    const date = parseDate(cell.date);
    const key = `${date.getUTCFullYear()}-${date.getUTCMonth()}`;
    if (ticks.at(-1)?.key !== key) ticks.push({ key, text: monthFormatter.format(date), column: cell.column });
    return ticks;
  }, []);
  return { cells, columnCount, monthTicks };
}

export function ContributionCalendarChart({ data }: ContributionCalendarChartProps) {
  const { locale } = useI18n();
  const scrollerRef = useRef<HTMLDivElement>(null);
  const canvasRef = useRef<HTMLCanvasElement>(null);
  const renderedCellsRef = useRef<RenderedCell[]>([]);
  const hoveredKeyRef = useRef<string | null>(null);
  const { show: showTooltip, hide: hideTooltip } = useTooltip();
  const hideTooltipRef = useRef(hideTooltip);
  hideTooltipRef.current = hideTooltip;
  const [axisLabels, setAxisLabels] = useState<AxisLabel[]>([]);
  const layout = useMemo(() => buildCalendarLayout(data, locale), [data, locale]);
  const tokenFormatter = useMemo(() => new Intl.NumberFormat(locale), [locale]);

  useLayoutEffect(() => {
    const scroller = scrollerRef.current;
    const canvas = canvasRef.current;
    if (!scroller || !canvas || !layout) return;

    let frame = 0;
    const draw = () => {
      const availableWidth = Math.floor(scroller.clientWidth);
      if (availableWidth <= 0) return;
      const totalGapX = Math.max(0, layout.columnCount - 1) * CALENDAR_CONFIG.cellGap;
      const cellWidth = Math.max(2, (availableWidth - totalGapX) / layout.columnCount);
      const cellHeight = Math.max(2, cellWidth * CALENDAR_CONFIG.cellAspectRatio);
      const height = Math.ceil(
        CALENDAR_CONFIG.rowCount * cellHeight + (CALENDAR_CONFIG.rowCount - 1) * CALENDAR_CONFIG.cellGap,
      );

      const dpr = window.devicePixelRatio || 1;
      canvas.width = Math.round(availableWidth * dpr);
      canvas.height = Math.round(height * dpr);
      canvas.style.width = `${availableWidth}px`;
      canvas.style.height = `${height}px`;

      const ctx = canvas.getContext("2d");
      if (!ctx) return;
      ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
      ctx.clearRect(0, 0, availableWidth, height);

      const radius = Math.min(2, cellWidth * 0.25);
      const rendered: RenderedCell[] = [];
      for (const cell of layout.cells) {
        const x = cellOffset(cell.column, cellWidth);
        const y = cellOffset(cell.row, cellHeight);
        ctx.fillStyle = levelColors[cell.level];
        ctx.beginPath();
        ctx.roundRect(x, y, cellWidth, cellHeight, radius);
        ctx.fill();
        rendered.push({ ...cell, x, y, width: cellWidth, height: cellHeight });
      }
      renderedCellsRef.current = rendered;

      const labels: AxisLabel[] = [];
      let lastRight = -Infinity;
      for (const tick of layout.monthTicks) {
        const left = cellOffset(tick.column, cellWidth);
        if (left >= lastRight + CALENDAR_CONFIG.axisLabelGap && left + CALENDAR_CONFIG.axisLabelWidth <= availableWidth + 4) {
          labels.push({ key: tick.key, text: tick.text, left });
          lastRight = left + CALENDAR_CONFIG.axisLabelWidth;
        }
      }
      setAxisLabels(labels);
    };

    const scheduleDraw = () => {
      window.cancelAnimationFrame(frame);
      frame = window.requestAnimationFrame(draw);
    };
    const observer = new ResizeObserver(scheduleDraw);
    observer.observe(scroller);
    draw();

    return () => {
      hideTooltipRef.current();
      observer.disconnect();
      window.cancelAnimationFrame(frame);
    };
  }, [layout]);

  const handleMouseMove = (event: MouseEvent<HTMLCanvasElement>) => {
    const canvas = canvasRef.current;
    if (!canvas) return;
    const bounds = canvas.getBoundingClientRect();
    const x = event.clientX - bounds.left;
    const y = event.clientY - bounds.top;
    const hit = renderedCellsRef.current.find(
      (cell) => x >= cell.x && x <= cell.x + cell.width && y >= cell.y && y <= cell.y + cell.height,
    );
    if (!hit) {
      if (hoveredKeyRef.current !== null) {
        hoveredKeyRef.current = null;
        hideTooltip();
      }
      return;
    }
    if (hoveredKeyRef.current === hit.date) return;
    hoveredKeyRef.current = hit.date;
    const anchor: TooltipAnchor = {
      contextElement: canvas,
      getBoundingClientRect: () => {
        const currentBounds = canvas.getBoundingClientRect();
        return new DOMRect(currentBounds.left + hit.x, currentBounds.top + hit.y, hit.width, hit.height);
      },
    };
    showTooltip(anchor, undefined, <div className={styles.tooltipContent}>
      <strong>{hit.date}</strong>
      <span>{t("Token 用量：{tokens}", { tokens: tokenFormatter.format(hit.tokens) })}</span>
    </div>);
  };

  const handleMouseLeave = () => {
    hoveredKeyRef.current = null;
    hideTooltip();
  };

  if (!layout) return null;

  return (
    <section className={styles.root} aria-label={t("过去一年的 Token 用量")}>
      <div ref={scrollerRef} className={styles.scroller}>
        <canvas
          ref={canvasRef}
          className={styles.canvas}
          role="img"
          aria-label={t("过去一年的 Token 用量日历")}
          onMouseMove={handleMouseMove}
          onMouseLeave={handleMouseLeave}
        />
        <div className={styles.axis} aria-hidden="true">
          {axisLabels.map((label) => <span key={label.key} style={{ left: label.left }}>{label.text}</span>)}
        </div>
      </div>
    </section>
  );
}

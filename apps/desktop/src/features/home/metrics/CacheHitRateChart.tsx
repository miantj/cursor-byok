import { useEffect, useState } from "react";
import styles from "./CacheHitRateChart.module.scss";

const VALUE_COLOR = "#40c463";
const TRACK_COLOR = "rgba(139, 148, 158, 0.20)";
const RADIUS = 63;
const ARC_LENGTH = Math.PI * RADIUS;
const ARC_PATH = `M ${100 - RADIUS} 70 A ${RADIUS} ${RADIUS} 0 0 1 ${100 + RADIUS} 70`;

export function CacheHitRateChart({ rate, animationKey = 0 }: { rate: number | null; animationKey?: number }) {
  const finiteRate = rate !== null && Number.isFinite(rate) ? rate : 0;
  const percentage = Math.max(0, Math.min(100, finiteRate * 100));
  const [displayedPercentage, setDisplayedPercentage] = useState(0);
  const label = rate !== null && Number.isFinite(rate) ? `${percentage.toFixed(2)}%` : "--";

  useEffect(() => {
    setDisplayedPercentage(0);
    let frame = requestAnimationFrame(() => {
      frame = requestAnimationFrame(() => setDisplayedPercentage(percentage));
    });
    return () => cancelAnimationFrame(frame);
  }, [animationKey, percentage]);

  const dashOffset = ARC_LENGTH * (1 - displayedPercentage / 100);

  return <div className={styles.root} role="img" aria-label={t("缓存命中率 {rate}", { rate: label })}>
    <svg className={styles.chart} viewBox="0 0 200 140" aria-hidden="true">
      <path d={ARC_PATH} fill="none" stroke={TRACK_COLOR} strokeWidth={11} strokeLinecap="round" />
      <path
        d={ARC_PATH}
        fill="none"
        stroke={displayedPercentage > 0 ? VALUE_COLOR : "transparent"}
        strokeWidth={11}
        strokeLinecap="round"
        strokeDasharray={ARC_LENGTH}
        strokeDashoffset={dashOffset}
        style={{ transition: displayedPercentage > 0 ? "stroke-dashoffset 1s cubic-bezier(0.22, 1, 0.36, 1)" : "none" }}
      />
    </svg>
    <div className={styles.label}>{label}</div>
  </div>;
}

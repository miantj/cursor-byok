import { useEffect, useState } from "react";
import styles from "./JsonEditor.module.scss";

function json(value: string) {
  try {
    return JSON.stringify(JSON.parse(value), null, 2);
  } catch {
    return null;
  }
}

export function formatStructuredText(value: string) {
  const whole = json(value);
  if (whole !== null) return whole;

  let changed = false;
  const formatted = value.split("\n").map((line) => {
    const match = /^(\s*data:\s*)(.*)$/.exec(line);
    if (!match || match[2] === "[DONE]") return line;
    const payload = json(match[2]);
    if (payload === null) return line;
    changed = true;
    return `${match[1]}${payload}`;
  }).join("\n");
  return changed ? formatted : value;
}

export function JsonEditor({ value, onChange, readOnly = false, autoFormat = true, detail = false, ariaLabel }: {
  value: string;
  onChange?: (value: string) => void;
  readOnly?: boolean;
  autoFormat?: boolean;
  detail?: boolean;
  ariaLabel: string;
}) {
  const [text, setText] = useState(() => (autoFormat ? formatStructuredText(value) : value));

  useEffect(() => {
    const next = readOnly && autoFormat ? formatStructuredText(value) : value;
    setText((current) => (current === next ? current : next));
  }, [autoFormat, readOnly, value]);

  const format = () => {
    const formatted = formatStructuredText(text);
    if (formatted === text) return;
    setText(formatted);
    onChange?.(formatted);
  };

  return <div className={[styles.root, detail && styles.detail].filter(Boolean).join(" ")}>
    <div className={styles.toolbar}>
      <button type="button" className={styles.formatButton} onClick={format}>{t("格式化")}</button>
    </div>
    <textarea
      className={styles.textarea}
      aria-label={ariaLabel}
      value={text}
      readOnly={readOnly}
      spellCheck={false}
      wrap="off"
      onChange={(event) => {
        const next = event.target.value;
        setText(next);
        onChange?.(next);
      }}
      onBlur={() => {
        if (!readOnly && autoFormat) format();
      }}
    />
  </div>;
}

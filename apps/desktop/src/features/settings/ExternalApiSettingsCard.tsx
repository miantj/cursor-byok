import { useEffect, useRef, useState } from "react";
import { api, type ExternalApiSettings } from "../../shared/api";
import { useAppStore } from "../../shared/store/appStore";
import { Button } from "../../shared/ui/Button";
import { FormField, SecretTextInput } from "../../shared/ui/FormControls";
import { Switch } from "../../shared/ui/Switch";
import { TitledCard } from "../../shared/ui/TitledCard";
import { useMessage } from "../../shared/ui/message";
import styles from "./ExternalApiSettingsCard.module.scss";

export function ExternalApiSettingsCard({ servicePort }: { servicePort: number }) {
  const { dataEpoch } = useAppStore();
  const message = useMessage();
  const [saved, setSaved] = useState<ExternalApiSettings | null>(null);
  const [draft, setDraft] = useState<ExternalApiSettings>({ enabled: false, api_key: "" });
  const [saving, setSaving] = useState(false);
  const revision = useRef(0);
  const savedRef = useRef(saved);
  const draftRef = useRef(draft);
  savedRef.current = saved;
  draftRef.current = draft;

  useEffect(() => {
    let active = true;
    const atStart = revision.current;
    void api.externalApiSettings().then((settings) => {
      if (!active || atStart !== revision.current) return;
      const currentSaved = savedRef.current;
      const currentDraft = draftRef.current;
      const dirty = currentSaved !== null
        && (currentDraft.enabled !== currentSaved.enabled || currentDraft.api_key !== currentSaved.api_key);
      setSaved(settings);
      if (!dirty) setDraft(settings);
    }).catch((cause: unknown) => {
      if (active) message(cause instanceof Error ? cause.message : String(cause));
    });
    return () => { active = false; };
  }, [message, dataEpoch]);

  const save = async () => {
    try {
      setSaving(true);
      const settings = await api.setExternalApiSettings(draft);
      revision.current++;
      setSaved(settings);
      setDraft(settings);
      message(t("外部 API 设置已保存"));
    } catch (cause) {
      message(cause instanceof Error ? cause.message : String(cause));
    } finally {
      setSaving(false);
    }
  };

  const address = servicePort > 0 ? `http://127.0.0.1:${servicePort}/byok/v1` : "—";
  const changed = saved && (saved.enabled !== draft.enabled || saved.api_key !== draft.api_key);

  return <TitledCard title={t("外部 API")} action={<Button size="small" variant="primary" disabled={!changed || saving} onClick={() => void save()}>
    {saving ? t("保存中…") : t("保存")}
  </Button>}>
    <div className={styles.content}>
      <div className={styles.row}>
        <div className={styles.description}>
          <strong>{t("开启外部 API")}</strong>
          <small>{t("允许本机应用使用密钥调用已配置的模型。")}</small>
        </div>
        <Switch label={t("开启外部 API")} checked={draft.enabled} disabled={!saved || saving}
          onChange={(enabled) => setDraft((current) => ({ ...current, enabled }))} />
      </div>
      <FormField label={t("API 密钥")} hint={t("开启后，所有外部请求都必须提供此密钥。")}> 
        <SecretTextInput value={draft.api_key} autoComplete="off" disabled={!saved || saving}
          onChange={(event) => setDraft((current) => ({ ...current, api_key: event.target.value }))} />
      </FormField>
      <div className={styles.address}>
        <strong>{t("基础地址")}</strong>
        <code>{address}</code>
      </div>
    </div>
  </TitledCard>;
}

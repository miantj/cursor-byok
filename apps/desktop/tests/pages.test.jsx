import { act } from "react";
import { createRoot } from "react-dom/client";
import { beforeEach, afterEach, expect, test, vi } from "vitest";
import { api } from "../src/shared/api";
import * as store from "../src/shared/store/appStore";
import * as languages from "../src/i18n/store";
import { HomePage } from "../src/features/home/HomePage";
import { CursorSettingsPage } from "../src/features/models/CursorSettingsPage";
import { SettingsPage } from "../src/features/settings/SettingsPage";
import { CommitSettingsCard } from "../src/features/settings/CommitSettingsCard";
import { ExternalApiSettingsCard } from "../src/features/settings/ExternalApiSettingsCard";

globalThis.t = (text) => text;
let state, root, page;

// Exercise page hooks with controlled API completion order, without mounting the
// native shell or its virtual scroll viewport. Inspect props passed to the views.
function Capture({ Page, params }) {
  page = Page(params);
  return null;
}
const render = (Page, params = {}) =>
  act(async () => {
    root.render(<Capture Page={Page} params={params} />);
  });
function props(name, match = () => true, node = page) {
  if (!node || typeof node !== "object") return;
  if ((node.type?.name ?? node.type) === name && match(node.props))
    return node.props;
  const children = Array.isArray(node)
    ? node
    : [
        node.props?.children,
        node.props?.action,
        ...(node.props?.sections ?? []).map((s) => s.content),
      ];
  for (const child of children) {
    if (!child) continue;
    const found = props(name, match, child);
    if (found) return found;
  }
}
beforeEach(() => {
  state = {
    ...store.appStore.getSnapshot(),
    dataEpoch: 1,
    cursorHarness: { ca: "ready" },
  };
  vi.spyOn(store, "useAppStore").mockImplementation(() => state);
  root = createRoot(document.createElement("div"));
});
afterEach(() => act(async () => root.unmount()));

test("changing filters clears stale values even on failure and filters the calendar", async () => {
  const pending = Promise.withResolvers();
  const overview = {
    metrics: { llm_calls: 37 },
    model_token_usage: [],
    token_usage_series: [
      {
        bucket_start_ms: new Date(2024, 1, 29).getTime(),
        input_tokens: 5,
        cache_read_tokens: 4,
        cache_write_tokens: 3,
        output_tokens: 2,
      },
    ],
  };
  const requests = vi.spyOn(api, "overview").mockResolvedValue(overview);
  await render(HomePage);
  const filter = () => props("OverviewTimeRangeFilter");
  const metrics = () => props("HomeMetrics");
  expect(metrics().data.llmCalls).toBe(37);
  expect(props("ContributionCalendarChart").data).toEqual([
    { date: "2024-02-29", tokens: 14 },
  ]);
  await act(async () => filter().onSelectedModelsChange(["foo"]));
  requests.mockImplementation((query) =>
    query.startMs ? pending.promise : Promise.resolve(overview),
  );
  await act(async () => metrics().onDateChange("2025-05-01", "2025-05-01"));
  expect(requests).toHaveBeenCalledWith({ modelHashes: ["foo"] });
  expect(metrics().data.llmCalls).toBe(0);
  await act(async () => pending.reject(new Error("offline")));
  expect(metrics().data.llmCalls).toBe(0);
  await act(async () => filter().onCustomOpenChange(true));
  await act(async () => filter().onSelectedModelsChange(["cancelled"]));
  await act(async () => filter().onCustomOpenChange(false));
  expect(filter().selectedModels).toEqual(["foo"]);
  await act(async () => filter().onSelect("week"));
  expect(requests.mock.lastCall[0].modelHashes).toEqual([]);
});

test("closing a model or changing its endpoint invalidates discovery", async () => {
  const late = Promise.withResolvers();
  vi.spyOn(api, "discoverModels").mockReturnValue(late.promise);
  await render(CursorSettingsPage);
  const add = () =>
    props("button", (p) => p["aria-label"] === "添加模型").onClick();
  const editor = () => props("CursorModelEditor");
  await act(async () => add());
  await act(async () => {
    void editor().onDiscover();
  });
  await act(async () =>
    props("Modal", (p) => p.title === "添加模型").onClose(),
  );
  await act(async () => add());
  expect(editor().discovering).toBe(false);
  await act(async () => {
    void editor().onDiscover();
  });
  const draft = editor().draft;
  await act(async () =>
    editor().onChange({ ...draft, model: { ...draft.model, base_url: "B" } }),
  );
  await act(async () => late.resolve({ models: ["from-A"] }));
  expect(editor().modelOptions).toEqual([]);
  expect(editor().discovering).toBe(false);
});

test("group retry skips rows whose hash changed on the first attempt", async () => {
  state.models = ["aaa", "bbb"].map((model_hash) => ({
    model_hash,
    model_id: model_hash,
    base_url: "https://a",
    api_key: "one",
    type: "openai",
  }));
  const refresh = vi.spyOn(store.appStore, "refresh").mockResolvedValue();
  const update = vi
    .spyOn(api, "updateModel")
    .mockImplementation(async (key, input) => {
      if (key === "bbb" && update.mock.calls.length === 2) throw Error("retry");
      return { ...input, model_hash: key + "-changed" };
    });
  await render(CursorSettingsPage);
  const cards = props(
    "CursorModelCards",
    undefined,
    props("LegacyModelImport").children({}),
  );
  await act(async () =>
    cards.onGroupSettings({ key: "a", models: state.models }),
  );
  const modal = () => props("Modal", (p) => p.title === "分组设置");
  await act(async () =>
    props(
      "TextInput",
      (p) => p.value === "https://a",
      modal().children,
    ).onChange({ target: { value: "https://new" } }),
  );
  await act(async () => modal().onSubmit());
  expect(refresh).toHaveBeenCalledOnce();
  await act(async () => modal().onSubmit());
  expect(update.mock.calls.map(([key]) => key)).toEqual(["aaa", "bbb", "bbb"]);
  expect(modal().open).toBe(false);
});

test("external API refresh cannot roll back a saved key", async () => {
  const late = Promise.withResolvers();
  const old = { enabled: true, api_key: "old" };
  vi.spyOn(api, "externalApiSettings")
    .mockResolvedValueOnce(old)
    .mockReturnValue(late.promise);
  vi.spyOn(api, "setExternalApiSettings").mockImplementation(async (d) => d);
  const mount = () => render(ExternalApiSettingsCard, { servicePort: 0 });
  await mount();
  await act(async () =>
    props("SecretTextInput").onChange({ target: { value: "edited" } }),
  );
  state.dataEpoch++;
  await mount();
  await act(async () => props("Button").onClick());
  await act(async () => late.resolve(old));
  expect(props("SecretTextInput").value).toBe("edited");
});

test("proxy and TAB retain both in-progress edits and successful saves", async () => {
  const late = Promise.withResolvers();
  const old = {
    mode: "custom",
    address: "old",
    username: "",
    auth_enabled: false,
  };
  vi.spyOn(api, "statisticsStorage").mockResolvedValue({});
  for (const key of ["proxySettings", "tabSettings"]) {
    vi.spyOn(api, key)
      .mockResolvedValueOnce(old)
      .mockResolvedValueOnce(old)
      .mockReturnValue(late.promise);
  }
  for (const key of ["setProxySettings", "setTabSettings"])
    vi.spyOn(api, key).mockImplementation(async (d) => d);
  await render(SettingsPage);
  const cards = () => [props("ProxySettingsCard"), props("TabSettingsCard")];
  await act(async () => cards().forEach((c) => c.onEdit()));
  await act(async () =>
    cards().forEach((c) => c.onDraftChange({ ...old, address: "edited" })),
  );
  state.dataEpoch++;
  await render(SettingsPage);
  for (const c of cards()) expect(c.draft.address).toBe("edited");
  state.dataEpoch++;
  await render(SettingsPage);
  await act(async () => cards().forEach((c) => c.onSave()));
  await act(async () => late.resolve(old));
  for (const c of cards()) expect(c.settings.address).toBe("edited");
});

test.each([true, false])(
  "Commit late GET cannot overwrite a save, language change=%s",
  async (changeLanguage) => {
    const lang = { locale: "en-US" };
    vi.spyOn(languages, "useI18n").mockImplementation(() => lang);
    const old = {
      model_id: "old",
      prompt: "",
      default_prompt: "default",
      prompt_locale: "en-US",
    };
    const late = Promise.withResolvers();
    vi.spyOn(api, "commitSettings")
      .mockResolvedValueOnce(old)
      .mockReturnValue(late.promise);
    const save = vi
      .spyOn(api, "setCommitSettings")
      .mockImplementation(async (d) => ({ ...old, ...d }));
    await render(CommitSettingsCard);
    const edit = () => props("button", (p) => p.children === "编辑").onClick();
    await act(async () => edit());
    await act(async () => props("ModelSelect").onChange("chosen"));
    if (changeLanguage) lang.locale = "zh-CN";
    else state.dataEpoch++;
    await render(CommitSettingsCard);
    await act(async () =>
      props("Button", (p) => p.children === "保存").onClick(),
    );
    await act(async () => late.resolve(old));
    expect(save.mock.calls.map(([d]) => d.model_id)).toEqual(["chosen"]);
    await act(async () => edit());
    expect(props("ModelSelect").value).toBe("chosen");
  },
);

test("the model editor only saves valid manual thinking budgets", async () => {
  const create = vi.spyOn(store.appStore, "createModels").mockResolvedValue([]);
  await render(CursorSettingsPage);
  await act(async () =>
    props("button", (p) => p["aria-label"] === "添加模型").onClick(),
  );
  const editor = () => props("CursorModelEditor");
  const setBudget = async (budget, max) => {
    const draft = editor().draft;
    await act(async () =>
      editor().onChange({
        ...draft,
        model: {
          ...draft.model,
          type: "anthropic",
          display_name: "test",
          model_id: "test",
          base_url: "https://example.com",
          api_key: "test",
          tooltip_data: "test",
          thinking_budget_tokens: budget,
          anthropic_max_tokens: max,
        },
      }),
    );
    await act(async () =>
      props("Modal", (p) => p.title === "添加模型").onSubmit(),
    );
  };
  await setBudget(1023, 4096);
  await setBudget(4096, 4096);
  await setBudget(65000, null);
  expect(create).not.toHaveBeenCalled();
  await setBudget(1024, 4096);
  await setBudget(null, null);
  expect(create).toHaveBeenCalledTimes(2);
});

test("a user save waits for an in-flight Commit language update", async () => {
  const lang = { locale: "en-US" };
  vi.spyOn(languages, "useI18n").mockImplementation(() => lang);
  const old = {
    model_id: "old",
    prompt: "",
    default_prompt: "default",
    prompt_locale: "en-US",
  };
  vi.spyOn(api, "commitSettings").mockResolvedValue(old);
  const sync = Promise.withResolvers();
  const save = vi
    .spyOn(api, "setCommitSettings")
    .mockReturnValueOnce(sync.promise)
    .mockImplementation(async (d) => ({ ...old, ...d }));
  await render(CommitSettingsCard);
  await act(async () =>
    props("button", (p) => p.children === "编辑").onClick(),
  );
  await act(async () => props("ModelSelect").onChange("chosen"));
  lang.locale = "zh-CN";
  await render(CommitSettingsCard);
  await act(async () => {
    void props("Button", (p) => p.children === "保存").onClick();
  });
  expect(save.mock.calls.map(([d]) => d.model_id)).toEqual(["old"]);
  await act(async () => sync.resolve({ ...old, prompt_locale: "zh-CN" }));
  expect(save.mock.calls.map(([d]) => d.model_id)).toEqual(["old", "chosen"]);
});

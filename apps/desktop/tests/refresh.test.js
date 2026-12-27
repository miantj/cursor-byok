import { expect, test, vi } from "vitest";
import { api } from "../src/shared/api";
import { appStore } from "../src/shared/store/appStore";

test("polls slower than the refresh interval keep advancing", async () => {
  const pending = [];
  vi.spyOn(api, "calls").mockImplementation(() => {
    const request = Promise.withResolvers();
    pending.push(request);
    return request.promise;
  });
  let current = appStore.refreshCalls();
  for (let i = 0; i < 4; i++) {
    const next = appStore.refreshCalls();
    pending[i].resolve([i]);
    await current;
    expect(appStore.getSnapshot().calls).toEqual([i]);
    current = next;
  }
  pending[4].resolve([4]);
  await current;
});

test.each([
  ["refresh", "refreshCalls"],
  ["refreshCalls", "refresh"],
])("late %s cannot overwrite %s", async (first, second) => {
  for (const key of [
    "models",
    "observability",
    "ports",
    "pricingSettings",
    "cursorHarness",
  ]) {
    vi.spyOn(api, key).mockResolvedValue({});
  }
  const late = Promise.withResolvers();
  vi.spyOn(api, "calls")
    .mockReturnValueOnce(late.promise)
    .mockResolvedValue(["new"]);
  const earlier = appStore[first]();
  await appStore[second]();
  late.resolve(["old"]);
  await earlier;
  expect(appStore.getSnapshot().calls).toEqual(["new"]);
});

test("a refresh started before a port save cannot restore the old ports", async () => {
  const late = Promise.withResolvers();
  for (const key of [
    "models",
    "calls",
    "observability",
    "pricingSettings",
    "cursorHarness",
  ]) {
    vi.spyOn(api, key).mockResolvedValue({});
  }
  vi.spyOn(api, "ports").mockReturnValue(late.promise);
  const saved = { service_port: 333, proxy_port: 444 };
  vi.spyOn(api, "setPorts").mockResolvedValue(saved);
  const earlier = appStore.refresh();
  expect(await appStore.updatePorts(saved)).toBe(true);
  late.resolve({ service_port: 11, proxy_port: 22 });
  await earlier;
  expect(appStore.getSnapshot().ports).toEqual(saved);
});

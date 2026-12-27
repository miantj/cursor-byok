import { act } from "react";
import { createRoot } from "react-dom/client";
import { afterEach, beforeEach, expect, test, vi } from "vitest";
import { Select } from "../src/shared/ui/Select";
import { TruncatedButton } from "../src/shared/ui/TruncatedButton";

const tooltip = vi.hoisted(() => ({ show: vi.fn(), hide: vi.fn() }));
vi.mock("../src/shared/ui/Tooltip", () => ({ useTooltip: () => tooltip }));
vi.mock("../src/shared/virtual/VirtualList", () => ({
  VirtualList: ({ items, children }) => children(items[0], 0),
}));
vi.mock("@floating-ui/dom", () => ({ autoUpdate: () => () => {} }));
let root, host;
beforeEach(() => {
  host = document.body.appendChild(document.createElement("div"));
  root = createRoot(host);
});
afterEach(async () => {
  await act(async () => root.unmount());
  host.remove();
});

test.each(["Escape", "outside"])(
  "Select restores focus on %s dismissal",
  async (dismiss) => {
    await act(async () =>
      root.render(
        <Select
          value="x"
          options={[{ value: "x", label: "X" }]}
          ariaLabel="test"
          onChange={vi.fn()}
        />,
      ),
    );
    const trigger = host.querySelector("button");
    await act(async () => trigger.click());
    const option = document.querySelector('[role="option"]');
    option.focus();
    expect(document.activeElement).toBe(option);
    await act(async () => {
      if (dismiss === "Escape")
        option.dispatchEvent(
          new KeyboardEvent("keydown", { key: "Escape", bubbles: true }),
        );
      else
        document.body.dispatchEvent(
          new PointerEvent("pointerdown", { bubbles: true }),
        );
    });
    expect(document.querySelector('[role="listbox"]')).toBeNull();
    expect(document.activeElement).toBe(trigger);
  },
);

test("truncated text keeps the focused button and the caller's focus handler", async () => {
  const focus = vi.fn();
  await act(async () =>
    root.render(<TruncatedButton label="long" onFocus={focus} />),
  );
  const button = host.querySelector("button");
  vi.spyOn(button, "matches").mockImplementation(
    (selector) => selector === ":focus-visible",
  );
  await act(async () => button.focus());
  expect(tooltip.show).not.toHaveBeenCalled();
  await act(async () => button.blur());
  Object.defineProperty(
    button.querySelector("span:last-child"),
    "scrollWidth",
    { value: 100 },
  );
  await act(async () => button.focus());
  expect(document.activeElement).toBe(button);
  expect(focus).toHaveBeenCalledTimes(2);
  expect(tooltip.show).toHaveBeenCalledOnce();
  expect(button.hasAttribute("aria-describedby")).toBe(true);
});

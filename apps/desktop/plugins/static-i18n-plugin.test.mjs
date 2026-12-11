import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { test } from "node:test";
import { staticI18nPlugin } from "./static-i18n-plugin.ts";

test("scans and transforms t calls with comments or parentheses", (context) => {
  const root = mkdtempSync(path.join(tmpdir(), "static-i18n-"));
  context.after(() => rmSync(root, { recursive: true, force: true }));
  const locales = path.join(root, "src/i18n/locales");
  mkdirSync(locales, { recursive: true });
  const file = path.join(root, "src/index.ts");
  const code = 't /* comment */ ("保存");';
  writeFileSync(file, code);

  const plugin = staticI18nPlugin();
  plugin.configResolved({ root });
  assert.throws(() => plugin.buildStart(), /缺少译文：保存/);

  const id = createHash("sha256").update("保存").digest("hex").slice(0, 16);
  writeFileSync(path.join(locales, "en-US.json"), JSON.stringify({ [id]: "Save" }));
  writeFileSync(path.join(locales, "pt-BR.json"), JSON.stringify({ [id]: "Salvar" }));
  plugin.buildStart();
  assert.match(plugin.transform(code, file).code, /__staticI18nT \/\* comment \*\/ \("保存"\)/);
  assert.match(plugin.transform('(t)("保存");', file).code, /\(__staticI18nT\)\("保存"\)/);
});

Object.defineProperty(globalThis, "localStorage", {
  configurable: true,
  value: jsdom.window.localStorage,
});
globalThis.IS_REACT_ACT_ENVIRONMENT = true;

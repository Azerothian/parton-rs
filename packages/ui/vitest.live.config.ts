import { defineConfig } from "vitest/config";

// `pnpm test:live`: the data layer against a running parton-rs server
// (`PARTON_URL`); see __tests__/live/server.test.ts. examples/parton-server's
// `ui_live` test starts one and runs this.
export default defineConfig({
  test: {
    environment: "node",
    include: ["__tests__/live/**/*.test.ts"],
    testTimeout: 60_000,
  },
});

/// <reference types="vitest" />
import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";
import externals from "rollup-plugin-node-externals";

// Declarations come from `tsc -p tsconfig.build.json` (package.json `build`).
export default defineConfig({
  cacheDir: "node_modules/.vite",
  plugins: [
    react(),
    { ...externals({ deps: true, peerDeps: true }), enforce: "pre" },
  ],
  build: {
    minify: true,
    sourcemap: true,
    lib: {
      entry: {
        index: "./src/index.tsx",
        testing: "./src/testing.tsx",
        vite: "./src/vite.ts",
        "tools/build": "./src/tools/build.ts",
      },
      fileName: (format, name) => `${name}.${format}.js`,
      formats: ["es", "cjs"],
    },
  },
  test: {
    environment: "jsdom",
    setupFiles: ["./vitest.setup.ts"],
    globals: true,
    include: ["__tests__/**/*.test.{ts,tsx}"],
    exclude: ["__tests__/live/**", "node_modules/**"],
  },
});

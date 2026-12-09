import path from "node:path";
import { fileURLToPath } from "node:url";
import { cloudflareTest, readD1Migrations } from "@cloudflare/vitest-plugin";
import { defineConfig } from "vitest/config";

const root = path.dirname(fileURLToPath(import.meta.url));

// Runs the real Worker in workerd with a local D1 (SQLite) and R2 bucket, applying the same
// migrations/ files that production uses. No wrangler.toml needed (it is gitignored).
export default defineConfig(async () => {
  const migrations = await readD1Migrations(path.join(root, "migrations"));
  return {
    plugins: [
      cloudflareTest({
        main: "./src/index.ts",
        miniflare: {
          compatibilityDate: "2026-12-01",
          d1Databases: ["DB"],
          r2Buckets: ["TICKS_BUCKET"],
          bindings: {
            MM_API_TOKEN: "test-token-0123456789abcdef",
            TEST_MIGRATIONS: migrations,
          },
        },
      }),
    ],
    test: {
      include: ["test/**/*.test.ts"],
      setupFiles: ["./test/apply-migrations.ts"],
    },
  };
});

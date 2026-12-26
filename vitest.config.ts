import { defineConfig } from "vitest/config";

export default defineConfig({
  test: {
    // The integration tests start many databases. More at once only makes them time out.
    maxWorkers: 3,
    projects: [
      {
        test: {
          name: "unit",
          include: ["{packages,services,tools,tests}/**/*.test.ts"],
          exclude: ["**/node_modules/**", "**/*.int.test.ts"],
        },
      },
      {
        test: {
          name: "integration",
          include: ["{packages,services,tools,tests}/**/*.int.test.ts"],
          exclude: ["**/node_modules/**"],
          testTimeout: 120_000,
          hookTimeout: 180_000,
        },
      },
    ],
  },
});

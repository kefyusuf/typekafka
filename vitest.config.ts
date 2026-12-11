import { defineConfig } from 'vitest/config';

export default defineConfig({
  test: {
    include: ['packages/**/test/**/*.test.ts', 'apps/**/test/**/*.test.ts'],
    // The Docker-gated real-Kafka integration suite lives under
    // `test/integration` and runs via `npm run test:integration` (needs
    // Docker). Keep it out of the default `npm test` so the unit suite runs
    // anywhere with no Docker dependency.
    exclude: ['**/node_modules/**', '**/dist/**', '**/test/integration/**'],
    environment: 'node',
    coverage: {
      provider: 'v8',
      reporter: ['text-summary', 'html', 'json-summary'],
      reportsDirectory: 'coverage',
      include: ['packages/*/src/**/*.ts', 'apps/*/src/**/*.ts'],
      exclude: [
        '**/*.d.ts',
        // Entry composition roots (wiring, tested via smoke/integration):
        'apps/*/src/main.ts',
        // React UI shell: logic-bearing components are covered via
        // extracted pure helpers where practical; JSX rendering itself is
        // exercised in Docker smoke tests rather than unit DOM tests.
        'apps/web/src/ui/**',
      ],
      // Floors set just below the measured baseline at introduction time;
      // raise as coverage improves rather than lowering to pass.
      thresholds: {
        lines: 85,
        functions: 80,
        branches: 75,
        statements: 85,
      },
    },
  },
});

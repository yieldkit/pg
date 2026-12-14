import { fmtConfig } from '@yieldkit/oxlint-config';
import oxlintConfig from '@yieldkit/oxlint-config/effect';
import { defineConfig } from 'vite-plus';

/**
 * Paths neither the formatter nor the linter touches: build output, packed tarballs and coverage.
 */
const ignoredPatterns = ['coverage/**', '*.tgz', 'pnpm-lock.yaml'];

/**
 * Tests that start PostgreSQL (and PgBouncer) in Docker through Testcontainers.
 */
const integrationTests = 'src/**/*.integration.test.ts';

/**
 * Per-test and per-hook limit for the integration suite: a cold run pulls the images first.
 */
const INTEGRATION_TIMEOUT_MS = 300_000;

export default defineConfig({
  pack: {
    entry: ['src/index.ts', 'src/testing/index.ts'],
    platform: 'node',
    format: ['esm'],
    dts: true,
    unbundle: true,
    fixedExtension: false,
  },
  staged: {
    '*': 'effect-tsgo vp check --fix',
  },
  fmt: {
    ...fmtConfig,
    ignorePatterns: [...fmtConfig.ignorePatterns, ...ignoredPatterns],
  },
  lint: {
    ...oxlintConfig,
    ignorePatterns: [...oxlintConfig.ignorePatterns, ...ignoredPatterns],
    rules: {
      ...oxlintConfig.rules,
      // The PostgreSQL layers use `effect/sql` and `@effect/sql-pg`. The peer ranges admit patch
      // releases of the tested minor version.
      'effecttsgo/unstable-api-usage': 'off',
    },
    overrides: [
      ...oxlintConfig.overrides,
      {
        // Tests and fixtures run effects directly.
        files: ['src/**/*.test.ts', 'src/**/*.fixture.ts'],
        rules: {
          'slop/no-effect-run-outside-entry': 'off',
        },
      },
      {
        // `@yieldkit/pg/testing` is a Promise API for test runners: `migrateTo` is the edge where
        // the migration effects run.
        files: ['src/testing/**'],
        rules: {
          'slop/no-effect-run-outside-entry': 'off',
        },
      },
      {
        files: ['src/index.ts', 'src/testing/index.ts'],
        rules: {
          'oxc/no-barrel-file': 'off',
        },
      },
      {
        files: ['scripts/**/*.mjs'],
        rules: {
          'no-console': 'off',
          // Plain Node scripts without Effect: JSON comes from files this repository controls.
          'slop/no-raw-json-parse': 'off',
        },
      },
    ],
  },
  test: {
    projects: [
      {
        extends: true,
        test: {
          name: 'unit',
          include: ['src/**/*.test.ts'],
          exclude: [integrationTests],
        },
      },
      {
        extends: true,
        test: {
          name: 'integration',
          include: [integrationTests],
          testTimeout: INTEGRATION_TIMEOUT_MS,
          hookTimeout: INTEGRATION_TIMEOUT_MS,
          // Each file starts its own container; one at a time keeps lock-wait and backoff timings
          // stable on small CI runners.
          fileParallelism: false,
        },
      },
    ],
  },
  run: {
    cache: { scripts: false, tasks: true },
  },
});

import eslint from '@eslint/js';
import tseslint from 'typescript-eslint';
import reactHooks from 'eslint-plugin-react-hooks';

export default tseslint.config(
  {
    // patches/ is vendored third-party code (see patches/README.md); never lint it as ours.
    ignores: ['**/dist/**', '**/node_modules/**', '**/coverage/**', 'eslint.config.js', 'patches/**'],
  },
  eslint.configs.recommended,
  // Type-aware rules (no-floating-promises, no-misused-promises, unsafe-*,
  // await-thenable, …) over the whole repo…
  ...tseslint.configs.recommendedTypeChecked,
  {
    languageOptions: {
      parserOptions: {
        projectService: {
          allowDefaultProject: [
            'vitest.config.ts',
            'vitest.integration.config.ts',
          ],
        },
        tsconfigRootDir: import.meta.dirname,
      },
    },
  },
  {
    // …except tests, where async fire-and-forget assertions are idiomatic
    // and type-aware rules mostly add noise. Base recommended still applies.
    files: ['**/*.test.{ts,tsx}', '**/test/**/*.{ts,tsx}'],
    ...tseslint.configs.disableTypeChecked,
  },
  {
    // React hooks rules for the web UI only.
    files: ['apps/web/src/ui/**/*.{ts,tsx}'],
    plugins: {
      'react-hooks': reactHooks,
    },
    rules: {
      'react-hooks/rules-of-hooks': 'error',
      'react-hooks/exhaustive-deps': 'warn',
    },
  },
  {
    files: ['scripts/**/*.mjs'],
    ...tseslint.configs.disableTypeChecked,
    languageOptions: {
      // Plain JS utility scripts have no TS project; lint them untyped.
      parserOptions: { projectService: false },
      globals: { console: 'readonly', process: 'readonly' },
    },
  },
  {
    rules: {
      '@typescript-eslint/no-unused-vars': [
        'error',
        { argsIgnorePattern: '^_', varsIgnorePattern: '^_' },
      ],
    },
  },
);

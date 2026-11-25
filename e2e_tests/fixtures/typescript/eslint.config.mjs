// The fixtures use the rules of the TypeScript package, with this directory's
// tsconfig.json. Run ESLint from the TypeScript package, which has the plugins.
import base from '../../../typescript/eslint.config.mjs';

export default [
  ...base,
  {
    files: ['src/**/*.ts'],
    languageOptions: {
      parserOptions: { project: ['./tsconfig.json'], tsconfigRootDir: import.meta.dirname },
    },
    settings: {
      'import/resolver': { typescript: { project: ['./tsconfig.json'] } },
    },
  },
];

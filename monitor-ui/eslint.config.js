import js from "@eslint/js";
import tseslint from "typescript-eslint";
import reactHooks from "eslint-plugin-react-hooks";

/**
 * Monarch v0.4 TypeScript / React / RxJS Strict Lint Policy (R-30)
 *
 * 1:1 translation of all applicable Scala 21-Point Plain FP + WartRemover + Scapegoat +
 * Scalafix + AGENTS.md (R-01..R-29) guardrails into deterministic TypeScript AST checks.
 */

const SHARED_FORBIDDEN_SYNTAX = [
  {
    selector: "WhileStatement",
    message:
      "Scala Scalafix/Wart.While parity (R-30): while loops are forbidden; use pure array transforms or RxJS operators.",
  },
  {
    selector: "DoWhileStatement",
    message:
      "Scala Scalafix/Wart.While parity (R-30): do-while loops are forbidden; use pure array transforms or RxJS operators.",
  },
];

const UNTYPED_RECORD_SYNTAX = [
  {
    selector:
      "TSTypeReference[typeName.name='Record'] > TSTypeParameterInstantiation > :matches(TSAnyKeyword, TSUnknownKeyword)",
    message:
      "Scala Rule 1 / R-21 parity (R-30): Record<_, any|unknown> is forbidden outside src/protocol/ codec boundaries; define a typed schema.",
  },
];

const PURE_STATE_SYNTAX = [
  ...SHARED_FORBIDDEN_SYNTAX,
  ...UNTYPED_RECORD_SYNTAX,
  {
    selector: "ThrowStatement",
    message:
      "Scala Rule 9 / noThrows parity (R-30): src/state/ must never throw; return a typed discriminated Result with MonitorRejectCodes.",
  },
  {
    selector: "VariableDeclaration[kind='let']",
    message:
      "Scala Wart.Var / noVars parity (R-30): src/state/ must be 100% immutable (const only, zero let).",
  },
  {
    selector: "AssignmentExpression",
    message:
      "Scala R-17 immutable state parity (R-30): mutating assignments are forbidden in src/state/; return new immutable records.",
  },
  {
    selector: "UpdateExpression",
    message:
      "Scala R-17 immutable state parity (R-30): ++/-- mutation operators are forbidden in src/state/.",
  },
  {
    selector:
      "CallExpression[callee.property.name=/^(push|pop|shift|unshift|splice|sort|reverse|fill|copyWithin)$/]",
    message:
      "Scala Wart.MutableDataStructures parity (R-30): mutating Array methods are forbidden in src/state/; use readonly spread/map/filter/toSorted.",
  },
];

const PROTOCOL_SYNTAX = [
  ...SHARED_FORBIDDEN_SYNTAX,
  {
    selector: "ThrowStatement",
    message:
      "Scala Rule 9 / R-21 parity (R-30): src/protocol/ decoders must use Zod safeParse and return a typed DecodeResult, never throw.",
  },
];

const STREAMS_SYNTAX = [
  ...SHARED_FORBIDDEN_SYNTAX,
  ...UNTYPED_RECORD_SYNTAX,
  {
    selector: "CallExpression[callee.object.name='JSON'][callee.property.name='parse']",
    message:
      "Scala Rule 1 / R-21 parity (R-30): JSON.parse is forbidden in src/streams/; delegate boundary decoding to src/protocol/ Zod decoders.",
  },
];

const COMPONENT_SYNTAX = [
  ...SHARED_FORBIDDEN_SYNTAX,
  ...UNTYPED_RECORD_SYNTAX,
  {
    selector: "CallExpression[callee.object.name='JSON'][callee.property.name='parse']",
    message:
      "Scala Rule 1 / R-21 parity (R-30): JSON.parse is forbidden in React components; decode exclusively in src/protocol/.",
  },
  {
    selector: "CallExpression[callee.property.name='subscribe']",
    message:
      "Scala R-24 RxJS Sovereignty parity (R-30): raw .subscribe() is forbidden inside React components; consume Observables via useObservable()/useStoreSelector() in src/streams/.",
  },
];

export default tseslint.config(
  {
    ignores: [
      "dist/**",
      "node_modules/**",
      "scripts/**",
      "playwright-report/**",
      "test-results/**",
      "eslint.config.js",
      "postcss.config.js",
      "vite.config.ts",
      "vitest.config.ts",
      "playwright.config.ts",
      "tailwind.config.ts",
    ],
  },
  js.configs.recommended,
  ...tseslint.configs.strictTypeChecked.map((cfg) => ({
    ...cfg,
    files: ["src/**/*.{ts,tsx}", "e2e/**/*.{ts,tsx}"],
  })),
  {
    files: ["src/**/*.{ts,tsx}", "e2e/**/*.{ts,tsx}"],
    languageOptions: {
      parserOptions: {
        projectService: true,
        tsconfigRootDir: import.meta.dirname,
      },
    },
    plugins: {
      "react-hooks": reactHooks,
    },
    rules: {
      ...reactHooks.configs.recommended.rules,

      // Rule 1 (R-21): Type safety end-to-end — zero any / unsafe propagation
      "@typescript-eslint/no-explicit-any": "error",
      "@typescript-eslint/no-unsafe-assignment": "error",
      "@typescript-eslint/no-unsafe-member-access": "error",
      "@typescript-eslint/no-unsafe-call": "error",
      "@typescript-eslint/no-unsafe-return": "error",
      "@typescript-eslint/no-unsafe-argument": "error",

      // Rule 2 (noAsInstanceOf): Zero type assertions, non-null assertions, or @ts-ignore bypasses
      "@typescript-eslint/consistent-type-assertions": [
        "error",
        { assertionStyle: "never" },
      ],
      "@typescript-eslint/no-non-null-assertion": "error",
      "@typescript-eslint/no-non-null-asserted-optional-chain": "error",
      "@typescript-eslint/ban-ts-comment": [
        "error",
        {
          "ts-expect-error": true,
          "ts-ignore": true,
          "ts-nocheck": true,
          "ts-check": false,
        },
      ],

      // Rule 3 (R-19): Exhaustive discriminated-union matching (default cannot hide missing cases)
      "@typescript-eslint/switch-exhaustiveness-check": [
        "error",
        {
          considerDefaultExhaustiveForUnions: false,
          requireDefaultForNonUnion: true,
        },
      ],
      "default-case-last": "error",

      // Rule 6: Strict null/boolean handling — never coerce nullable/string/number as boolean
      "@typescript-eslint/strict-boolean-expressions": [
        "error",
        {
          allowString: false,
          allowNumber: false,
          allowNullableObject: false,
          allowNullableBoolean: false,
          allowNullableString: false,
          allowNullableNumber: false,
          allowAny: false,
        },
      ],
      eqeqeq: ["error", "always"],

      // Rule 8: Never swallow errors or drop async Promises
      "no-empty": ["error", { allowEmptyCatch: false }],
      "@typescript-eslint/no-floating-promises": "error",
      "@typescript-eslint/no-misused-promises": "error",
      "@typescript-eslint/only-throw-error": "error",
      "no-promise-executor-return": "error",

      // Rules 13 & 14 (RemoveUnused / -Xlint:unused): Explicit return contracts & zero dead code
      "@typescript-eslint/no-unused-vars": [
        "error",
        {
          argsIgnorePattern: "^_",
          varsIgnorePattern: "^_",
          caughtErrorsIgnorePattern: "^_",
        },
      ],
      "@typescript-eslint/explicit-function-return-type": [
        "error",
        {
          allowExpressions: true,
          allowTypedFunctionExpressions: true,
          allowHigherOrderFunctions: true,
          allowConciseArrowFunctionExpressionsStartingWithVoid: true,
        },
      ],
      "@typescript-eslint/restrict-template-expressions": [
        "error",
        { allowNumber: true, allowBoolean: true },
      ],
      "no-unreachable": "error",
      "no-unreachable-loop": "error",

      // Rule 15 (CCN <= 10 & <= 600 LOC per production file)
      complexity: ["error", 10],
      "max-lines": [
        "error",
        { max: 600, skipBlankLines: false, skipComments: false },
      ],

      // Rules 17 & 18 (Immutability: zero var, no parameter mutation, readonly class fields)
      "no-var": "error",
      "prefer-const": "error",
      "no-param-reassign": ["error", { props: true }],
      "@typescript-eslint/prefer-readonly": "error",

      // Rule 21 & P1 Security: No console.log, eval, Function, or raw setInterval
      "no-console": "error",
      "no-eval": "error",
      "no-implied-eval": "error",
      "no-new-func": "error",
      "no-script-url": "error",
      "no-restricted-globals": [
        "error",
        {
          name: "setInterval",
          message:
            "R-24/R-30: Use RxJS interval()/timer() inside src/streams/ instead of raw setInterval.",
        },
      ],
      "no-restricted-syntax": [
        "error",
        ...SHARED_FORBIDDEN_SYNTAX,
        ...UNTYPED_RECORD_SYNTAX,
      ],
    },
  },

  // Layer Override 1: Pure Domain State Machine (src/state/) — 100% pure FP, zero I/O, zero wall-clock
  {
    files: ["src/state/**/*.{ts,tsx}"],
    ignores: ["src/state/**/*.test.{ts,tsx}"],
    rules: {
      "no-restricted-imports": [
        "error",
        {
          paths: [
            { name: "react", message: "G2 Layer Boundary: src/state/ must remain UI-framework free." },
            { name: "react-dom", message: "G2 Layer Boundary: src/state/ must remain UI-framework free." },
            { name: "rxjs", message: "G2 Layer Boundary: src/state/ is pure reducer logic; RxJS belongs in src/streams/." },
            { name: "lucide-react", message: "G2 Layer Boundary: src/state/ must not import UI icons." },
          ],
          patterns: [
            {
              group: ["**/streams/**", "**/components/**", "rxjs/**"],
              message: "G2 Layer Boundary: src/state/ cannot import streams/components/rxjs.",
            },
          ],
        },
      ],
      "no-restricted-globals": [
        "error",
        { name: "window", message: "G2 Layer Boundary: src/state/ must not touch browser globals." },
        { name: "document", message: "G2 Layer Boundary: src/state/ must not touch DOM globals." },
        { name: "fetch", message: "G2 Layer Boundary: src/state/ must not perform network I/O." },
        { name: "EventSource", message: "G2 Layer Boundary: src/state/ must not open SSE directly." },
        { name: "localStorage", message: "G2 Layer Boundary: src/state/ must not touch storage globals." },
        { name: "sessionStorage", message: "G2 Layer Boundary: src/state/ must not touch storage globals." },
        { name: "setTimeout", message: "G2 Layer Boundary: src/state/ must not schedule timers." },
        { name: "setInterval", message: "G2 Layer Boundary: src/state/ must not schedule timers." },
      ],
      "no-restricted-properties": [
        "error",
        {
          object: "Date",
          property: "now",
          message:
            "Scala Rule 21 deterministic clock parity (R-30): pass nowMillis explicitly into pure state transitions instead of calling Date.now().",
        },
        {
          object: "Math",
          property: "random",
          message:
            "Scala Rule 21 determinism parity (R-30): Math.random() is forbidden in pure src/state/.",
        },
      ],
      "no-restricted-syntax": ["error", ...PURE_STATE_SYNTAX],
    },
  },

  // Layer Override 2: Protocol Codec Boundary (src/protocol/) — Zod schemas only, no throw, no UI/RxJS
  {
    files: ["src/protocol/**/*.{ts,tsx}"],
    ignores: ["src/protocol/**/*.test.{ts,tsx}"],
    rules: {
      "no-restricted-imports": [
        "error",
        {
          paths: [
            { name: "react", message: "G2 Layer Boundary: src/protocol/ must not import React." },
            { name: "react-dom", message: "G2 Layer Boundary: src/protocol/ must not import ReactDOM." },
            { name: "rxjs", message: "G2 Layer Boundary: src/protocol/ must not import RxJS." },
            { name: "lucide-react", message: "G2 Layer Boundary: src/protocol/ must not import UI icons." },
          ],
          patterns: [
            {
              group: ["**/state/**", "**/streams/**", "**/components/**", "rxjs/**"],
              message: "G2 Layer Boundary: src/protocol/ is the bottom leaf layer.",
            },
          ],
        },
      ],
      "no-restricted-syntax": ["error", ...PROTOCOL_SYNTAX],
    },
  },

  // Layer Override 3: RxJS Reactive Data Layer (src/streams/) — no DOM/components, no raw JSON.parse
  {
    files: ["src/streams/**/*.{ts,tsx}"],
    ignores: ["src/streams/**/*.test.{ts,tsx}"],
    rules: {
      "no-restricted-imports": [
        "error",
        {
          paths: [
            { name: "react-dom", message: "G2 Layer Boundary: src/streams/ must not import react-dom." },
            { name: "lucide-react", message: "G2 Layer Boundary: src/streams/ must not import UI icons." },
          ],
          patterns: [
            {
              group: ["**/components/**"],
              message: "G2 Layer Boundary: src/streams/ must not depend on React components.",
            },
          ],
        },
      ],
      "no-restricted-syntax": ["error", ...STREAMS_SYNTAX],
    },
  },

  // Layer Override 4: React View Layer (src/components/ & src/App.tsx) — R-24 RxJS Sovereignty
  {
    files: ["src/components/**/*.{ts,tsx}", "src/App.tsx"],
    ignores: ["src/components/**/*.test.{ts,tsx}"],
    rules: {
      "no-restricted-globals": [
        "error",
        { name: "fetch", message: "R-24 RxJS Sovereignty: React components must never call fetch() directly; use src/streams/ RxJS store." },
        { name: "EventSource", message: "R-24 RxJS Sovereignty: React components must never open EventSource directly; use src/streams/ RxJS store." },
        { name: "setInterval", message: "R-24 RxJS Sovereignty: use RxJS timers in src/streams/, never raw setInterval." },
      ],
      "no-restricted-syntax": ["error", ...COMPONENT_SYNTAX],
    },
  },

  // Layer Override 5: Test Suites (*.test.ts / *.test.tsx / e2e/*.spec.ts) — R-27 <= 1500 LOC, still strict types
  {
    files: ["src/**/*.test.{ts,tsx}", "src/test/**/*.{ts,tsx}", "e2e/**/*.{ts,tsx}"],
    rules: {
      "max-lines": [
        "error",
        { max: 1500, skipBlankLines: false, skipComments: false },
      ],
      complexity: ["error", 15],
      "no-restricted-syntax": ["error", ...SHARED_FORBIDDEN_SYNTAX],
    },
  }
);

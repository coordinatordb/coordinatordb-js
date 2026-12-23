import { createInvalidConfigError } from "./errors.js";
import { formatSQLLiteral, quoteIdentifier } from "./sql.js";

let createFragment!: (text: string) => SqlFragment;

/**
 * Immutable, composable SQL fragment produced by the {@link sql} tagged template
 * and its builder helpers (`sql.ident`, `sql.list`, `sql.join`, `sql.and`,
 * `sql.or`, `sql.where`, `sql.value`, `sql.raw`).
 *
 * Values interpolated into `` sql`...` `` are automatically formatted as exact,
 * safely escaped CoordinatorDB SQL literals via {@link formatSQLLiteral}, while
 * nested `SqlFragment` instances are spliced directly as trusted SQL.
 *
 * @example
 * ```ts
 * import { sql } from "@coordinatordb/client";
 *
 * const filter = sql.where(
 *   sql`kind = ${"purchase"}`,
 *   sql`amount >= ${100}`
 * );
 * const query = sql`SELECT id, amount FROM ${sql.ident("events")} ${filter} ORDER BY id`;
 * const rows = await (await db.query(query)).all();
 * ```
 */
export class SqlFragment {
  private readonly text: string;

  static {
    createFragment = (text: string): SqlFragment => new SqlFragment(text);
  }

  private constructor(text: string) {
    this.text = text;
  }

  /**
   * Returns the rendered CoordinatorDB SQL text for this fragment.
   *
   * @returns Rendered SQL string.
   * @example
   * ```ts
   * const frag = sql`SELECT ${42} AS answer`;
   * console.log(frag.toSQL()); // "SELECT 42 AS answer"
   * ```
   */
  toSQL(): string {
    return this.text;
  }

  /**
   * Returns the rendered CoordinatorDB SQL text (alias of {@link toSQL}).
   *
   * @returns Rendered SQL string.
   * @example
   * ```ts
   * const frag = sql`SELECT 1`;
   * console.log(String(frag)); // "SELECT 1"
   * ```
   */
  toString(): string {
    return this.text;
  }

  /**
   * Reports whether this fragment contains no SQL tokens (empty or whitespace-only).
   *
   * @returns `true` if the fragment has no non-whitespace SQL content.
   * @example
   * ```ts
   * sql.empty.isEmpty(); // true
   * sql.where(null, false).isEmpty(); // true
   * sql`SELECT 1`.isEmpty(); // false
   * ```
   */
  isEmpty(): boolean {
    return this.text.trim().length === 0;
  }

  /**
   * Returns a new `SqlFragment` with `other` appended after this fragment.
   * Only accepts another `SqlFragment` (never a raw `string`) to prevent
   * accidental concatenation of untrusted user input.
   *
   * @param other - Trusted {@link SqlFragment} to append.
   * @returns A new combined `SqlFragment`.
   * @example
   * ```ts
   * const base = sql`SELECT * FROM ${sql.ident("events")}`;
   * const limited = base.append(sql` LIMIT ${10}`);
   * ```
   */
  append(other: SqlFragment): SqlFragment {
    if (!(other instanceof SqlFragment)) {
      throw createInvalidConfigError(
        "SqlFragment.append() requires a SqlFragment; wrap trusted SQL with sql.raw() or values with sql.value()"
      );
    }
    if (this.text.length === 0) return other;
    if (other.text.length === 0) return this;
    return createFragment(this.text + other.text);
  }
}

/**
 * SQL query or statement accepted by `Executor` methods (`query`, `queryAs`,
 * `exec`, `export`) — either a plain SQL string or a composable {@link SqlFragment}.
 *
 * @example
 * ```ts
 * import { sql, type SqlInput } from "@coordinatordb/client";
 *
 * const a: SqlInput = "SELECT 1";
 * const b: SqlInput = sql`SELECT ${1}`;
 * ```
 */
export type SqlInput = string | SqlFragment;

/** Falsy-friendly condition or fragment item accepted by `sql.join`, `sql.and`, `sql.or`, and `sql.where`. */
export type SqlFragmentInput = SqlFragment | null | undefined | false;

/**
 * Callable interface for the {@link sql} tagged template builder and its helper methods.
 */
export interface SqlTag {
  /**
   * Tagged template literal that safely builds a composable {@link SqlFragment}.
   *
   * - Nested {@link SqlFragment} values are spliced verbatim as SQL.
   * - All other interpolated values (strings, numbers, `bigint`, `boolean`,
   *   `Date`, `CoordinatorDate`, `Decimal`, `UUID`, `Uint8Array`, arrays, maps,
   *   objects, `null`/`undefined`) are formatted via {@link formatSQLLiteral}.
   *
   * @param strings - Static SQL template segments.
   * @param values - Interpolated values or nested {@link SqlFragment} instances.
   * @returns A new immutable {@link SqlFragment}.
   * @example
   * ```ts
   * const query = sql`
   *   SELECT id, amount
   *   FROM ${sql.ident("analytics", "events")}
   *   WHERE kind = ${"purchase"} AND id IN (${sql.list([1, 2, 3])})
   * `;
   * ```
   */
  (strings: TemplateStringsArray, ...values: readonly unknown[]): SqlFragment;

  /**
   * Singleton empty {@link SqlFragment} (`""`). Useful as a no-op branch in
   * conditional SQL composition.
   *
   * @example
   * ```ts
   * const orderBy = sortAsc ? sql`ORDER BY id ASC` : sql.empty;
   * const q = sql`SELECT * FROM events ${orderBy}`;
   * ```
   */
  readonly empty: SqlFragment;

  /**
   * Wraps a trusted raw SQL keyword or snippet as a {@link SqlFragment}.
   *
   * **Security warning:** Never pass untrusted user input to `sql.raw()`.
   * Use interpolated values (`sql\`...\``) or {@link SqlTag.value} for data
   * and {@link SqlTag.ident} for table/column identifiers.
   *
   * @param text - Trusted raw SQL snippet.
   * @returns A {@link SqlFragment} containing `text` verbatim.
   * @example
   * ```ts
   * const dir = ascending ? sql.raw("ASC") : sql.raw("DESC");
   * const q = sql`SELECT id FROM events ORDER BY id ${dir}`;
   * ```
   */
  raw(text: string): SqlFragment;

  /**
   * Explicitly formats a single data value as an exact, safely escaped
   * CoordinatorDB SQL literal {@link SqlFragment}.
   *
   * @param v - JS/TS value to format as a CoordinatorDB SQL literal.
   * @returns A {@link SqlFragment} containing the escaped SQL literal.
   * @example
   * ```ts
   * const literal = sql.value("O'Reilly"); // "'O\\'Reilly'"
   * ```
   */
  value(v: unknown): SqlFragment;

  /**
   * Safely quotes one or more SQL identifier parts (table, column, or qualified
   * `database.table` / `table.column`) using CoordinatorDB double-quoted
   * identifier escaping (escaping both `\` and `"`), joining parts with `.`.
   *
   * Rejects zero parts or any empty/whitespace-only part with
   * `ClientError("INVALID_CONFIG")`.
   *
   * @param parts - One or more non-empty identifier segments.
   * @returns A {@link SqlFragment} containing the quoted (and dot-joined) identifier.
   * @example
   * ```ts
   * sql.ident("events");               // `"events"`
   * sql.ident("analytics", "events");  // `"analytics"."events"`
   * ```
   */
  ident(...parts: readonly string[]): SqlFragment;

  /**
   * Formats a non-empty iterable of values (or nested {@link SqlFragment}s) as a
   * comma-separated SQL list, suitable for `IN (...)` or `VALUES (...)`.
   *
   * Throws `ClientError("INVALID_CONFIG")` if `values` is empty.
   *
   * @param values - Non-empty iterable of values or {@link SqlFragment}s.
   * @returns A comma-separated {@link SqlFragment}.
   * @example
   * ```ts
   * const q = sql`SELECT * FROM events WHERE kind IN (${sql.list(["signup", "purchase"])})`;
   * ```
   */
  list(values: Iterable<unknown>): SqlFragment;

  /**
   * Joins an iterable of optional {@link SqlFragment}s with a separator,
   * automatically skipping `null`, `undefined`, `false`, and empty fragments.
   *
   * @param fragments - Iterable of fragments or falsy placeholders to skip.
   * @param separator - Separator string or {@link SqlFragment} (defaults to `", "`).
   * @returns The joined {@link SqlFragment}, or {@link SqlTag.empty} if none remain.
   * @example
   * ```ts
   * const cols = sql.join([sql.ident("id"), includeKind && sql.ident("kind")]);
   * const q = sql`SELECT ${cols} FROM events`;
   * ```
   */
  join(
    fragments: Iterable<SqlFragmentInput>,
    separator?: string | SqlFragment
  ): SqlFragment;

  /**
   * Combines non-empty condition fragments with ` AND `, skipping `null`,
   * `undefined`, `false`, and empty fragments. When more than one condition is
   * present, each condition is wrapped in parentheses to preserve boolean
   * operator precedence.
   *
   * @param conditions - Condition fragments or falsy placeholders to skip.
   * @returns Combined predicate {@link SqlFragment}, or {@link SqlTag.empty} if none remain.
   * @example
   * ```ts
   * const pred = sql.and(
   *   sql`active = ${true}`,
   *   sql.or(sql`role = ${"admin"}`, sql`role = ${"owner"}`)
   * );
   * // "(active = true) AND ((role = 'admin') OR (role = 'owner'))"
   * ```
   */
  and(...conditions: readonly SqlFragmentInput[]): SqlFragment;

  /**
   * Combines non-empty condition fragments with ` OR `, skipping `null`,
   * `undefined`, `false`, and empty fragments. When more than one condition is
   * present, each condition is wrapped in parentheses to preserve boolean
   * operator precedence.
   *
   * @param conditions - Condition fragments or falsy placeholders to skip.
   * @returns Combined predicate {@link SqlFragment}, or {@link SqlTag.empty} if none remain.
   * @example
   * ```ts
   * const pred = sql.or(sql`kind = ${"signup"}`, sql`kind = ${"upgrade"}`);
   * // "(kind = 'signup') OR (kind = 'upgrade')"
   * ```
   */
  or(...conditions: readonly SqlFragmentInput[]): SqlFragment;

  /**
   * Builds a `WHERE <conditions>` clause combining all non-empty conditions with
   * {@link SqlTag.and}, or returns {@link SqlTag.empty} when no conditions apply.
   *
   * @param conditions - Condition fragments or falsy placeholders to skip.
   * @returns `WHERE ...` {@link SqlFragment}, or {@link SqlTag.empty} if all conditions are skipped.
   * @example
   * ```ts
   * const q = sql`
   *   SELECT id, kind FROM events
   *   ${sql.where(
   *     kind ? sql`kind = ${kind}` : null,
   *     minId !== undefined ? sql`id >= ${minId}` : false
   *   )}
   *   ORDER BY id
   * `;
   * ```
   */
  where(...conditions: readonly SqlFragmentInput[]): SqlFragment;
}

const EMPTY_FRAGMENT: SqlFragment = createFragment("");

function assertIterableNotString<T>(value: unknown, fnName: string): Iterable<T> {
  if (
    typeof value === "string" ||
    value === null ||
    value === undefined ||
    typeof (value as { [Symbol.iterator]?: unknown })[Symbol.iterator] !== "function"
  ) {
    throw createInvalidConfigError(`${fnName}() expects an iterable (e.g. an array)`);
  }
  return value as Iterable<T>;
}

function collectNonEmptyFragments(
  items: Iterable<SqlFragmentInput>,
  fnName: string
): SqlFragment[] {
  const out: SqlFragment[] = [];
  for (const item of items) {
    if (item === null || item === undefined || item === false) {
      continue;
    }
    if (!(item instanceof SqlFragment)) {
      throw createInvalidConfigError(
        `${fnName}() items must be SqlFragment, null, undefined, or false`
      );
    }
    if (!item.isEmpty()) {
      out.push(item);
    }
  }
  return out;
}

function combineBoolean(
  conditions: readonly SqlFragmentInput[],
  op: " AND " | " OR ",
  fnName: string
): SqlFragment {
  const active = collectNonEmptyFragments(conditions, fnName);
  if (active.length === 0) return EMPTY_FRAGMENT;
  if (active.length === 1) return active[0];
  return createFragment(active.map((c) => `(${c.toSQL()})`).join(op));
}

function sqlTagImpl(
  strings: TemplateStringsArray,
  ...values: readonly unknown[]
): SqlFragment {
  if (!Array.isArray(strings) || strings.length === 0) {
    throw createInvalidConfigError("sql must be invoked as a tagged template literal: sql`...`");
  }
  let out = strings[0];
  for (let i = 0; i < values.length; i++) {
    const v = values[i];
    out += v instanceof SqlFragment ? v.toSQL() : formatSQLLiteral(v);
    out += strings[i + 1] ?? "";
  }
  return out.length === 0 ? EMPTY_FRAGMENT : createFragment(out);
}

/**
 * Safe, composable SQL tagged template builder for CoordinatorDB.
 *
 * Interpolated values are automatically formatted as exact, safely escaped
 * CoordinatorDB SQL literals, while nested {@link SqlFragment} instances
 * (created via `` sql`...` ``, `sql.ident`, `sql.list`, `sql.join`, `sql.and`,
 * `sql.or`, `sql.where`, `sql.value`, or `sql.raw`) are composed directly.
 *
 * @example
 * ```ts
 * import { connect, sql } from "@coordinatordb/client";
 *
 * const db = connect("coordinatordb://127.0.0.1:24702/default");
 * const q = sql`
 *   SELECT id, kind, amount
 *   FROM ${sql.ident("events")}
 *   ${sql.where(
 *     sql`kind IN (${sql.list(["purchase", "upgrade"])})`,
 *     sql`amount > ${0}`
 *   )}
 *   ORDER BY id
 * `;
 * const rows = await (await db.query(q)).all();
 * ```
 */
export const sql: SqlTag = Object.assign(sqlTagImpl, {
  empty: EMPTY_FRAGMENT,

  raw(text: string): SqlFragment {
    if (typeof text !== "string") {
      throw createInvalidConfigError("sql.raw() requires a string");
    }
    return text.length === 0 ? EMPTY_FRAGMENT : createFragment(text);
  },

  value(v: unknown): SqlFragment {
    if (v instanceof SqlFragment) {
      throw createInvalidConfigError("sql.value() accepts a data value, not a SqlFragment");
    }
    return createFragment(formatSQLLiteral(v));
  },

  ident(...parts: readonly string[]): SqlFragment {
    if (parts.length === 0) {
      throw createInvalidConfigError("sql.ident() requires at least one identifier part");
    }
    const quoted = parts.map((part) => {
      if (typeof part !== "string" || part.trim().length === 0) {
        throw createInvalidConfigError(
          "sql.ident() identifier part cannot be empty or whitespace-only"
        );
      }
      return quoteIdentifier(part);
    });
    return createFragment(quoted.join("."));
  },

  list(values: Iterable<unknown>): SqlFragment {
    const iter = assertIterableNotString<unknown>(values, "sql.list");
    const formatted: string[] = [];
    for (const v of iter) {
      formatted.push(v instanceof SqlFragment ? v.toSQL() : formatSQLLiteral(v));
    }
    if (formatted.length === 0) {
      throw createInvalidConfigError("sql.list() requires at least one value");
    }
    return createFragment(formatted.join(", "));
  },

  join(
    fragments: Iterable<SqlFragmentInput>,
    separator: string | SqlFragment = ", "
  ): SqlFragment {
    const iter = assertIterableNotString<SqlFragmentInput>(fragments, "sql.join");
    let sep: string;
    if (separator instanceof SqlFragment) {
      sep = separator.toSQL();
    } else if (typeof separator === "string") {
      sep = separator;
    } else {
      throw createInvalidConfigError("sql.join() separator must be a string or SqlFragment");
    }
    const active = collectNonEmptyFragments(iter, "sql.join");
    if (active.length === 0) return EMPTY_FRAGMENT;
    return createFragment(active.map((f) => f.toSQL()).join(sep));
  },

  and(...conditions: readonly SqlFragmentInput[]): SqlFragment {
    return combineBoolean(conditions, " AND ", "sql.and");
  },

  or(...conditions: readonly SqlFragmentInput[]): SqlFragment {
    return combineBoolean(conditions, " OR ", "sql.or");
  },

  where(...conditions: readonly SqlFragmentInput[]): SqlFragment {
    const combined = combineBoolean(conditions, " AND ", "sql.where");
    if (combined.isEmpty()) return EMPTY_FRAGMENT;
    return createFragment(`WHERE ${combined.toSQL()}`);
  },
});

/**
 * Resolves a {@link SqlInput} (`string | SqlFragment`) into its SQL string.
 *
 * @internal
 */
export function resolveSqlInput(input: SqlInput): string {
  if (input instanceof SqlFragment) {
    return input.toSQL();
  }
  if (typeof input === "string") {
    return input;
  }
  throw createInvalidConfigError("SQL input must be a string or SqlFragment");
}

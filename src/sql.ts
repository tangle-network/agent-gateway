export function requireSqlIdentifier(value: string): string {
  if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(value)) {
    throw new TypeError('SQL table name must contain only letters, digits, and underscores')
  }
  return value
}

/** An integer column. Drivers return large ones as text or bigint. */
export type SqlInteger = number | string | bigint

export function sqlSafeInteger(value: SqlInteger, column: string): number {
  const parsed = Number(value)
  if (!Number.isSafeInteger(parsed)) {
    throw new TypeError(`${column} must be a safe integer`)
  }
  return parsed
}

import type { DatabaseSync, SQLInputValue, SQLOutputValue, StatementSync } from 'node:sqlite';

export type Row = Record<string, unknown>;

const MAX_CACHED_STATEMENTS = 512;

// One statement cache per SQLite connection. Transactions stay with the operation
// that needs atomicity, including writes spanning several storage modules.
export class SqliteSession {
  private readonly statements = new Map<string, StatementSync>();

  public constructor(
    public readonly database: DatabaseSync,
    public readonly vectorAvailable: boolean,
  ) {}

  public prepare(sql: string): StatementSync {
    let statement = this.statements.get(sql);
    if (!statement) {
      if (this.statements.size >= MAX_CACHED_STATEMENTS) this.statements.clear();
      statement = this.database.prepare(sql);
      this.statements.set(sql, statement);
    }
    return statement;
  }

  public allRows(sql: string, ...parameters: SQLInputValue[]): Row[] {
    return this.prepare(sql).all(...parameters);
  }

  public getRow(
    sql: string,
    ...parameters: SQLInputValue[]
  ): Record<string, SQLOutputValue> | undefined {
    return this.prepare(sql).get(...parameters);
  }

  public requireRow(sql: string, ...parameters: SQLInputValue[]): Record<string, SQLOutputValue> {
    const row = this.getRow(sql, ...parameters);
    if (!row) throw new Error('Database invariant failed: expected a row');
    return row;
  }
}

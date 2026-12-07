import { createPool, type Pool, type PoolConnection } from "mysql2/promise";
import { buildSchemaProbes, createSchemaMismatchError } from "../schema-verification.js";
import { resolveMySqlTableNames, type MySqlTableNames } from "./table-names.js";

const SCHEMA_VERSION = 1;
// v2: lease_token + fencing_token on the runs table (lease fencing).
const LEASE_FENCING_SCHEMA_VERSION = 2;
const MYSQL_IDENTIFIER_MAX_LENGTH = 64;

function qi(name: string): string {
  return `\`${name.replace(/`/g, "``")}\``;
}

function migrationLockName(tablePrefix: string | undefined): string {
  const base = (tablePrefix && tablePrefix.trim()) ? tablePrefix.trim() : "default";
  const safe = base.replace(/[^A-Za-z0-9_]/g, "_");
  const raw = `durablestack_migrate_${safe}`;
  return raw.length <= MYSQL_IDENTIFIER_MAX_LENGTH ? raw : raw.slice(0, MYSQL_IDENTIFIER_MAX_LENGTH);
}

export async function migrateMySql(pool: Pool, tablePrefix: string | undefined): Promise<void> {
  const tables = resolveMySqlTableNames(tablePrefix);
  await applyMySqlMigrations(pool, tablePrefix, tables);
  await verifyMySqlSchema(pool, tables);
}

async function verifyMySqlSchema(pool: Pool, tables: MySqlTableNames): Promise<void> {
  for (const probe of buildSchemaProbes(tables, qi)) {
    try {
      await pool.query(probe.sql);
    } catch (error) {
      throw createSchemaMismatchError(probe.table, error);
    }
  }
}

async function applyMySqlMigrations(pool: Pool, tablePrefix: string | undefined, tables: MySqlTableNames): Promise<void> {
  const lockName = migrationLockName(tablePrefix);

  // GET_LOCK is per-connection in MySQL, so the lock must be acquired, held,
  // and released on a single dedicated connection — never through pool.query.
  const conn = await pool.getConnection();
  try {
    const [lockRows] = await conn.query(`select get_lock(?, 30) as acquired`, [lockName]);
    const acquired = Number((lockRows as Array<{ acquired: unknown }>)[0]?.acquired ?? 0) === 1;
    if (!acquired) {
      throw new Error(`Failed to acquire MySQL migration lock '${lockName}'.`);
    }

    try {
      await conn.query(`
        create table if not exists ${qi(tables.migrations)} (
          version int primary key,
          applied_at_utc datetime(3) not null
        ) engine=InnoDB;
      `);

      const [existing] = await conn.query(`select version from ${qi(tables.migrations)} where version = ?`, [SCHEMA_VERSION]);
      const existingRows = existing as Array<{ version: number }>;
      if (existingRows.length === 0) {
      await conn.beginTransaction();

      await conn.query(`
        create table if not exists ${qi(tables.jobs)} (
          job_name varchar(191) primary key,
          job_type varchar(191) not null,
          cron_expression varchar(255) not null,
          time_zone varchar(100) not null,
          max_attempts int not null,
          enabled tinyint(1) not null,
          allow_concurrent_runs tinyint(1) not null,
          retry_behavior varchar(32) null,
          retry_initial_delay_seconds int null,
          next_run_at_utc datetime(3) not null,
          updated_at_utc datetime(3) not null
        ) engine=InnoDB;
      `);

      await conn.query(`
        create table if not exists ${qi(tables.runs)} (
          id char(36) primary key,
          job_name varchar(191) not null,
          job_type varchar(191) not null,
          status varchar(32) not null,
          scheduled_for_utc datetime(3) not null,
          schedule_slot_utc datetime(3) null,
          started_at_utc datetime(3) null,
          completed_at_utc datetime(3) null,
          attempt int not null,
          max_attempts int not null,
          lease_owner varchar(191) null,
          lease_until_utc datetime(3) null,
          payload_json json null,
          error_message text null,
          created_at_utc datetime(3) not null,
          index ix_runs_status_scheduled (status, scheduled_for_utc),
          index ix_runs_job_name_scheduled (job_name, scheduled_for_utc),
          unique key ux_runs_recurring_slot (job_name, schedule_slot_utc)
        ) engine=InnoDB;
      `);

      await conn.query(`
        create table if not exists ${qi(tables.runtimeCommandReceipts)} (
          command_id varchar(191) primary key,
          status varchar(32) not null,
          error_code varchar(100) null,
          error_message text null,
          run_id char(36) null,
          recorded_at_utc datetime(3) not null,
          completed_at_utc datetime(3) null,
          uploaded_at_utc datetime(3) null,
          lease_owner varchar(191) null,
          lease_until_utc datetime(3) null
        ) engine=InnoDB;
      `);

      await conn.query(
        `insert into ${qi(tables.migrations)} (version, applied_at_utc)
         values (?, utc_timestamp(3))
         on duplicate key update applied_at_utc = applied_at_utc`,
        [SCHEMA_VERSION]
      );

      await conn.commit();
      }

      await applyMySqlLeaseFencing(conn, tables);
    } catch (error) {
      try {
        await conn.rollback();
      } catch {
        // preserve the original error when the connection itself is broken
      }
      throw error;
    } finally {
      try {
        await conn.query("select release_lock(?)", [lockName]);
      } catch {
        // lock is released automatically when the connection closes
      }
    }
  } finally {
    conn.release();
  }
}

async function applyMySqlLeaseFencing(conn: PoolConnection, tables: MySqlTableNames): Promise<void> {
  const [applied] = await conn.query(`select version from ${qi(tables.migrations)} where version = ?`, [LEASE_FENCING_SCHEMA_VERSION]);
  if ((applied as Array<unknown>).length > 0) {
    return;
  }

  // MySQL 8.0 has no "add column if not exists", so check information_schema first.
  // Existing rows get lease_token null and fencing_token 0.
  const addColumnIfMissing = async (column: string, definition: string) => {
    const [rows] = await conn.query(
      `select 1 from information_schema.columns where table_schema = database() and table_name = ? and column_name = ?`,
      [tables.runs, column]
    );
    if ((rows as Array<unknown>).length === 0) {
      await conn.query(`alter table ${qi(tables.runs)} add column ${column} ${definition}`);
    }
  };
  await addColumnIfMissing("lease_token", "char(36) null");
  await addColumnIfMissing("fencing_token", "bigint not null default 0");

  await conn.query(
    `insert into ${qi(tables.migrations)} (version, applied_at_utc)
     values (?, utc_timestamp(3))
     on duplicate key update applied_at_utc = applied_at_utc`,
    [LEASE_FENCING_SCHEMA_VERSION]
  );
}

export function createMySqlPool(connectionString: string): Pool {
  return createPool({
    uri: connectionString,
    timezone: "Z",
    dateStrings: true,
    waitForConnections: true,
    connectionLimit: 10,
    queueLimit: 0
  });
}

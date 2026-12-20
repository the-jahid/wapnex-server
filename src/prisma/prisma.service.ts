import { Injectable, OnModuleDestroy, OnModuleInit } from '@nestjs/common';
import { ConfigService } from '@nestjs/config';
import { PrismaPg } from '@prisma/adapter-pg';
import { Pool, PoolClient, PoolConfig } from 'pg';
import { PrismaClient } from '../generated/prisma/client';

// Database connections this server opens (pg's default is 10). A reply takes
// ~15–20 round trips, so 100 messages arriving at once queue on the pool;
// with the server in Frankfurt and the database in Ireland (~20ms a trip)
// 10 connections added seconds for the last person. DATABASE_URL is
// Supabase's transaction pooler, which accepts this many clients.
const POOL_SIZE = 30;

// pg closes a connection after 10s idle, so every burst after a quiet spell
// opened up to 30 new ones at once, each a TLS + SCRAM handshake through
// Supavisor. Those handshakes are what fail: Supavisor answers 08006
// "(EAUTHTIMEOUT) timeout while waiting for message" and every service
// touching the DB in that second fails with it. Warm connections skip the
// handshake, so keep them for 5 minutes.
const IDLE_MS = 5 * 60_000;
const CONNECT_TIMEOUT_MS = 20_000;
const CONNECT_ATTEMPTS = 3;

// When the network between here and the database changes (a new public IP, a
// NAT that forgot the connection), a warm connection dies without either side
// hearing of it, and the next query waited ~20s and failed (2026-12-19). One
// that sat idle this long is asked for an answer before it is handed out.
const CHECK_AFTER_IDLE_MS = 5_000;
const CHECK_TIMEOUT_MS = 5_000;

// Options for every $transaction. Prisma's defaults give a transaction 2s to
// get a connection and 5s to finish. With ~200 numbers writing Signal keys,
// a reconnect wave keeps all POOL_SIZE connections busy for longer than 2s, and
// transactions failed with P2028 "Unable to start a transaction in the given
// time" (deleting a number, replacing a link, 2026-11-23). Agent saves hit the
// same limits on 2026-11-18.
export const TX_OPTIONS = { maxWait: 10_000, timeout: 20_000 };

// A failed connect() never sent a query, so it is always safe to try again.
// pool.query() goes through connect() too, so this covers every statement.
class RetryingPool extends Pool {
  private readonly releasedAt = new WeakMap<PoolClient, number>();

  constructor(config: PoolConfig) {
    super(config);
    this.on('release', (_err, client) => {
      this.releasedAt.set(client, Date.now());
    });
  }

  connect(): Promise<PoolClient>;
  connect(
    callback: (
      err: Error | undefined,
      client: PoolClient | undefined,
      done: (release?: unknown) => void,
    ) => void,
  ): void;
  connect(
    callback?: (
      err: Error | undefined,
      client: PoolClient | undefined,
      done: (release?: unknown) => void,
    ) => void,
  ): Promise<PoolClient> | void {
    const result = this.connectWithRetry();
    if (!callback) return result;
    result.then(
      (client) =>
        callback(undefined, client, (err) => client.release(err as Error)),
      (err: Error) => callback(err, undefined, () => {}),
    );
  }

  private async connectWithRetry(): Promise<PoolClient> {
    for (let attempt = 1; ; attempt++) {
      try {
        return await this.connectLive();
      } catch (err) {
        if (this.ending || attempt >= CONNECT_ATTEMPTS) throw err;
        await new Promise((r) =>
          setTimeout(r, 250 * attempt + Math.random() * 250),
        );
      }
    }
  }

  // Only the check is sent on a dead connection, never the caller's query, so
  // moving on to another one is safe for writes too. Ends at the latest when
  // no idle connection is left and the pool opens a new one.
  private async connectLive(): Promise<PoolClient> {
    for (;;) {
      const client = await super.connect();
      const releasedAt = this.releasedAt.get(client);
      if (
        releasedAt === undefined ||
        Date.now() - releasedAt < CHECK_AFTER_IDLE_MS ||
        (await this.answers(client))
      ) {
        return client;
      }
    }
  }

  // Whether the connection still answers; one that doesn't leaves the pool.
  private async answers(client: PoolClient): Promise<boolean> {
    // A checked-out client has no error listener, and an unheard 'error' event
    // would end the process.
    const ignore = () => undefined;
    client.on('error', ignore);
    let timer: NodeJS.Timeout | undefined;
    try {
      await Promise.race([
        client.query('SELECT 1'),
        new Promise<never>((_, reject) => {
          timer = setTimeout(
            () => reject(new Error('idle connection did not answer')),
            CHECK_TIMEOUT_MS,
          );
        }),
      ]);
      client.off('error', ignore);
      return true;
    } catch (err) {
      client.release(err as Error);
      return false;
    } finally {
      clearTimeout(timer);
    }
  }
}

@Injectable()
export class PrismaService
  extends PrismaClient
  implements OnModuleInit, OnModuleDestroy
{
  // The same connections, for what Prisma doesn't do (chat memory).
  readonly pool: Pool;

  constructor(config: ConfigService) {
    const pool = new RetryingPool({
      connectionString: config.getOrThrow<string>('DATABASE_URL'),
      max: POOL_SIZE,
      idleTimeoutMillis: IDLE_MS,
      connectionTimeoutMillis: CONNECT_TIMEOUT_MS,
      keepAlive: true,
    });
    super({ adapter: new PrismaPg(pool, { disposeExternalPool: true }) });
    this.pool = pool;
  }

  async onModuleInit() {
    await this.$connect();
  }

  async onModuleDestroy() {
    await this.$disconnect();
  }
}

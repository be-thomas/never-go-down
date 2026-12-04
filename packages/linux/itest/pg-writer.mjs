// An ordinary, unmodified Node.js worker: ONE Postgres connection, an INSERT every 20ms, a
// per-writer sequence number. No retries, no reconnect, no idempotency keys: if the
// connection ever breaks, it logs and exits non-zero. Every row records the Postgres
// backend pid that executed it, so "one connection for the whole run" is checkable in SQL.
import pg from 'pg';

const arg = (k, d) => {
  const i = process.argv.indexOf(`--${k}`);
  return i >= 0 ? process.argv[i + 1] : d;
};
const writer = arg('name', 'writer');
const client = new pg.Client({ host: arg('host', '172.31.0.100'), user: 'ngd', password: 'ngd', database: 'ngd' });
client.on('error', (e) => {
  console.error('connection error', e.message);
  process.exit(3);
});
client.on('end', () => process.exit(4));

await client.connect();
await client.query(`CREATE TABLE IF NOT EXISTS events (
  id bigserial PRIMARY KEY,
  writer text NOT NULL,
  seq int NOT NULL,
  backend int NOT NULL DEFAULT pg_backend_pid(),
  at timestamptz NOT NULL DEFAULT clock_timestamp()
)`);
let seq = 0;
for (;;) {
  seq++;
  await client.query('INSERT INTO events (writer, seq) VALUES ($1, $2)', [writer, seq]);
  await new Promise((r) => setTimeout(r, 20));
}

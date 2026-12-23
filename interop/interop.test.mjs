// Two real Socket.IO servers sharing @socket.io/redis-adapter: what this crate emits must reach the right clients of
// both, once. Needs a Redis (REDIS_URL) and `cargo build --example emit`.
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import path from 'node:path';
import { after, before, beforeEach, test } from 'node:test';
import { createAdapter } from '@socket.io/redis-adapter';
import { Redis } from 'ioredis';
import { Server } from 'socket.io';
import { io as connect } from 'socket.io-client';

const url = process.env.REDIS_URL ?? 'redis://127.0.0.1:6379';
const bin = process.env.EMIT_BIN ?? path.resolve(import.meta.dirname, '../target/debug/examples/emit');
const closers = [];
const clients = {};
let got = [];

before(async () => {
  for (const s of ['1', '2']) {
    const pub = new Redis(url);
    const sub = pub.duplicate();
    // Subscribing on a connection that is still opening can fail (ioredis' ready check runs in subscriber mode).
    await Promise.all([pub, sub].map((c) => new Promise((r) => c.once('ready', r))));
    const server = new Server(0, { adapter: createAdapter(pub, sub) });
    closers.push(() => (server.close(), pub.disconnect(), sub.disconnect()));
    const port = server.httpServer.address().port;
    for (const nsp of ['/', '/admin']) {
      server.of(nsp).on('connection', (socket) => socket.join(socket.handshake.auth.rooms));
      const name = `${nsp}${s}`;
      const socket = connect(`http://127.0.0.1:${port}${nsp}`, { auth: { rooms: [`server${s}`, 'all'] }, transports: ['websocket'] });
      clients[name] = socket;
      closers.push(() => socket.close());
      socket.onAny((event, payload) => got.push([name, event, payload]));
      await new Promise((r) => socket.on('connect', r));
    }
  }
  await new Promise((r) => setTimeout(r, 200));
});
beforeEach(() => void (got = []));
after(() => closers.reverse().forEach((c) => c()));

const payload = { text: 'ñ 🎉', n: 1.5, big: 9007199254740991, list: [null, true, { a: [] }] };
async function emit(...args) {
  execFileSync(bin, [...args, 'hi', JSON.stringify(payload)]);
  await new Promise((r) => setTimeout(r, 200));
  for (const [, event, p] of got) assert.deepEqual([event, p], ['hi', payload]);
  return got.map(([name]) => name).sort();
}

test('one room', async () => assert.deepEqual(await emit('/', 'server1', '-'), ['/1']));
test('several rooms, once per client', async () => assert.deepEqual(await emit('/', 'server1,all', '-'), ['/1', '/2']));
test('everyone in the namespace', async () => assert.deepEqual(await emit('/admin', '-', '-'), ['/admin1', '/admin2']));
test('except a room', async () => assert.deepEqual(await emit('/', '-', 'server2'), ['/1']));
test('a room nobody is in', async () => assert.deepEqual(await emit('/', 'nobody', '-'), []));

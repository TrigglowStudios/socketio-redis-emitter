// Two real Socket.IO servers sharing @socket.io/redis-adapter: what this crate emits must reach the right clients of
// both, once. Needs a Redis (REDIS_URL) and `cargo build --examples`.
import assert from 'node:assert/strict';
import { execFile, execFileSync } from 'node:child_process';
import path from 'node:path';
import { after, before, beforeEach, test } from 'node:test';
import { promisify } from 'node:util';
import { createAdapter } from '@socket.io/redis-adapter';
import { Redis } from 'ioredis';
import { Server } from 'socket.io';
import { io as connect } from 'socket.io-client';

const url = process.env.REDIS_URL ?? 'redis://127.0.0.1:6379';
const bin = process.env.EMIT_BIN ?? path.resolve(import.meta.dirname, '../target/debug/examples/emit');
const counter = path.join(path.dirname(bin), 'sockets');
const closers = [];
const clients = {};
let got = [];

before(async () => {
  for (const s of ['1', '2']) {
    const pub = new Redis(url);
    const sub = pub.duplicate();
    // Subscribing on a connection that is still opening can fail (ioredis' ready check runs in subscriber mode).
    await Promise.all([pub, sub].map((c) => new Promise((r) => c.once('ready', r))));
    const server = new Server(0, { adapter: createAdapter(pub, sub, { publishOnSpecificResponseChannel: s === '2' }) });
    closers.push(() => (server.close(), pub.disconnect(), sub.disconnect()));
    const port = server.httpServer.address().port;
    for (const nsp of ['/', '/admin']) {
      server.of(nsp).on('connection', (socket) => {
        socket.data = { server: s, list: [1, null] };
        socket.join(socket.handshake.auth.rooms);
      });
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

// The servers that answer live in this process: it can't stop to wait.
const count = async (...args) => Number((await promisify(execFile)(counter, args, { timeout: 5000 })).stdout);
test('counts the sockets of a room on every server', async () => assert.equal(await count('/', 'all'), 2));
test('counts a socket in several rooms once', async () => assert.equal(await count('/', 'server1,all'), 2));
test('counts everyone in the namespace', async () => assert.equal(await count('/admin', '-'), 2));
test('counts nobody in an empty room', async () => assert.equal(await count('/', 'nobody'), 0));
test('counts nobody without servers', async () => assert.equal(await count('/other', 'all'), 0));

const fetched = async (...args) => {
  const { stdout } = await promisify(execFile)(path.join(path.dirname(bin), 'fetch_sockets'), args, { timeout: 5000 });
  return stdout.trim().split('\n').filter(Boolean).map((line) => JSON.parse(line)).sort((a, b) => (a.data.server < b.data.server ? -1 : 1));
};
test('fetches the sockets of a room with their rooms and data', async () => {
  const found = await fetched('/', 'all', '-');
  assert.deepEqual(found.map(({ id, rooms, data }) => [id, rooms, data]), ['1', '2'].map((s) => {
    const { id } = clients[`/${s}`];
    return [id, [id, `server${s}`, 'all'], { server: s, list: [1, null] }];
  }));
});
test('fetches them except those of another room', async () =>
  assert.deepEqual((await fetched('/admin', '-', 'server2')).map(({ id }) => id), [clients['/admin1'].id]));
test('fetches nobody from an empty room', async () => assert.deepEqual(await fetched('/', 'nobody', '-'), []));

// Last: it leaves the servers without some of their clients.
const disconnect = async (...args) => {
  const gone = [];
  for (const [name, socket] of Object.entries(clients)) socket.once('disconnect', (reason) => gone.push([name, reason]));
  execFileSync(path.join(path.dirname(bin), 'disconnect'), args);
  await new Promise((r) => setTimeout(r, 200));
  for (const socket of Object.values(clients)) socket.off('disconnect');
  return gone.sort();
};
test('disconnects nobody from an empty room', async () => assert.deepEqual(await disconnect('/', 'nobody', '-', 'true'), []));
test('disconnects a room, except another, from its namespace', async () =>
  assert.deepEqual(await disconnect('/admin', 'all', 'server2', 'false'), [['/admin1', 'io server disconnect']]));
test('closes the connection of a room on every server', async () =>
  assert.deepEqual((await disconnect('/', 'all', '-', 'true')).map(([name]) => name).filter((name) => /^\/\d/.test(name)), ['/1', '/2']));

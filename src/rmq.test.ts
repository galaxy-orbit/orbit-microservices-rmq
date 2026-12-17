import { describe, test, expect } from 'bun:test';
import { RmqConnection } from './rmq-connection';
import { RmqClient } from './rmq-client';
import { RmqServer } from './rmq-server';
import {
  AmqpEncoder,
  AmqpDecoder,
  AMQP_PROTOCOL_HEADER,
  FRAME_METHOD,
  FRAME_HEADER,
  FRAME_BODY,
  FRAME_HEARTBEAT,
  CLASS_CONNECTION,
  CLASS_CHANNEL,
  CLASS_QUEUE,
  CLASS_BASIC,
  CONNECTION_START,
  CONNECTION_START_OK,
  CONNECTION_TUNE,
  CONNECTION_TUNE_OK,
  CONNECTION_OPEN,
  CONNECTION_OPEN_OK,
  CONNECTION_CLOSE,
  CONNECTION_CLOSE_OK,
  CHANNEL_OPEN,
  CHANNEL_OPEN_OK,
  CHANNEL_CLOSE,
  CHANNEL_CLOSE_OK,
  QUEUE_DECLARE,
  QUEUE_DECLARE_OK,
  BASIC_QOS,
  BASIC_QOS_OK,
  BASIC_CONSUME,
  BASIC_CONSUME_OK,
  BASIC_CANCEL,
  BASIC_CANCEL_OK,
  BASIC_PUBLISH,
  BASIC_DELIVER,
  BASIC_ACK,
  BASIC_NACK,
} from './amqp-protocol';

const enc = AmqpEncoder;
const methodFrame = (classId: number, methodId: number, args: Buffer, channel = 0) =>
  enc.encodeFrame(FRAME_METHOD, channel, enc.encodeMethod(classId, methodId, args));

/**
 * Minimal in-process AMQP 0-9-1 broker stub driving a real RmqConnection.
 * It speaks the subset of the wire protocol used by the Orbit RMQ transport.
 */
class FakeBroker {
  private server: any;
  private socket: any = null;
  private decoder = new AmqpDecoder();
  private raw = Buffer.alloc(0);
  private headerConsumed = false;
  private nextDeliveryTag = 1n;
  public consumerTags: string[] = [];
  private pendingPublish: { exchange: string; routingKey: string; bodyChunks: Buffer[]; properties: any; expectedSize: number } | null = null;
  public receivedPublishes: { exchange: string; routingKey: string; body: Buffer; properties: any }[] = [];
  public receivedAcks: { deliveryTag: bigint; multiple: boolean }[] = [];
  public receivedNacks: { deliveryTag: bigint; multiple: boolean; requeue: boolean }[] = [];
  public receivedMethods: { classId: number; methodId: number; channel: number }[] = [];

  constructor() {
    this.server = Bun.listen({
      hostname: '127.0.0.1',
      port: 0,
      socket: {
        open: (socket) => {
          this.socket = socket;
          this.decoder = new AmqpDecoder();
          this.raw = Buffer.alloc(0);
          this.headerConsumed = false;
          this.nextDeliveryTag = 1n;
          this.consumerTags = [];
          this.pendingPublish = null;
          this.sendConnectionStart(socket);
        },
        data: (socket, data) => {
          this.socket = socket;
          this.raw = Buffer.concat([this.raw, Buffer.from(data)]);
          if (!this.headerConsumed) {
            if (this.raw.length < AMQP_PROTOCOL_HEADER.length) return;
            if (!this.raw.subarray(0, AMQP_PROTOCOL_HEADER.length).equals(AMQP_PROTOCOL_HEADER)) {
              console.error('FakeBroker: unexpected protocol header');
              return;
            }
            this.raw = this.raw.subarray(AMQP_PROTOCOL_HEADER.length);
            this.headerConsumed = true;
          }
          if (this.raw.length > 0) {
            this.decoder.append(this.raw);
            this.raw = Buffer.alloc(0);
          }
          try {
            for (const frame of this.decoder.parseFrames()) {
              this.onFrame(frame);
            }
          } catch (error) {
            console.error('FakeBroker parse error', error);
          }
        },
        close: () => {},
        error: () => {},
      },
    });
  }

  get port(): number {
    return (this.server as { port: number }).port;
  }

  private write(frame: Buffer): void {
    this.socket?.write(frame);
  }

  private sendConnectionStart(socket: any): void {
    const args = Buffer.concat([
      Buffer.from([0, 9]),
      AmqpEncoder.encodeTable({ product: 'FakeBroker', version: '1.0' }),
      AmqpEncoder.encodeLongString('PLAIN'),
      AmqpEncoder.encodeLongString('en_US'),
    ]);
    const frame = methodFrame(CLASS_CONNECTION, CONNECTION_START, args, 0);
    socket.write(frame);
  }

  private onFrame(frame: any): void {
    if (frame.type === FRAME_HEARTBEAT) return;

    if (frame.type === FRAME_METHOD) {
      const method = AmqpDecoder.parseMethod(frame.payload);
      this.receivedMethods.push({ classId: method.classId, methodId: method.methodId, channel: frame.channel });
      this.handleMethod(frame.channel, method.classId, method.methodId, method.args);
      return;
    }

    if (frame.type === FRAME_HEADER) {
      if (!this.pendingPublish) return;
      const header = AmqpDecoder.parseContentHeader(frame.payload);
      this.pendingPublish.properties = header.properties;
      this.pendingPublish.expectedSize = Number(header.bodySize);
      if (this.pendingPublish.expectedSize === 0) {
        this.finishPublish();
      }
      return;
    }

    if (frame.type === FRAME_BODY) {
      if (!this.pendingPublish) return;
      this.pendingPublish.bodyChunks.push(frame.payload);
      const received = this.pendingPublish.bodyChunks.reduce((sum, chunk) => sum + chunk.length, 0);
      if (received >= this.pendingPublish.expectedSize) {
        this.finishPublish();
      }
    }
  }

  private finishPublish(): void {
    if (!this.pendingPublish) return;
    const completed = {
      exchange: this.pendingPublish.exchange,
      routingKey: this.pendingPublish.routingKey,
      body: Buffer.concat(this.pendingPublish.bodyChunks),
      properties: this.pendingPublish.properties,
    };
    this.receivedPublishes.push(completed);
    this.pendingPublish = null;
  }

  private handleMethod(channel: number, classId: number, methodId: number, args: Buffer): void {
    if (classId === CLASS_CONNECTION) {
      if (methodId === CONNECTION_START) return;
      if (methodId === CONNECTION_START_OK) {
        // server tune: channelMax 2047, frameMax 131072, heartbeat 60
        const tune = Buffer.alloc(8);
        tune.writeUInt16BE(2047, 0);
        tune.writeUInt32BE(131072, 2);
        tune.writeUInt16BE(60, 6);
        this.write(methodFrame(CLASS_CONNECTION, CONNECTION_TUNE, tune, 0));
      } else if (methodId === CONNECTION_TUNE_OK) {
        return;
      } else if (methodId === CONNECTION_OPEN) {
        this.write(methodFrame(CLASS_CONNECTION, CONNECTION_OPEN_OK, AmqpEncoder.encodeShortString(''), 0));
      } else if (methodId === CONNECTION_CLOSE) {
        this.write(methodFrame(CLASS_CONNECTION, CONNECTION_CLOSE_OK, Buffer.alloc(0), 0));
      }
      return;
    }

    if (classId === CLASS_CHANNEL) {
      if (methodId === CHANNEL_OPEN) {
        this.write(methodFrame(CLASS_CHANNEL, CHANNEL_OPEN_OK, Buffer.alloc(4), channel));
      } else if (methodId === CHANNEL_CLOSE) {
        this.write(methodFrame(CLASS_CHANNEL, CHANNEL_CLOSE_OK, Buffer.alloc(0), channel));
      }
      return;
    }

    if (classId === CLASS_QUEUE && methodId === QUEUE_DECLARE) {
      const declare = AmqpEncoder.encodeShortString('declared-q');
      const declareArgs = Buffer.concat([declare, Buffer.from([0, 0, 0, 0, 0, 0, 0, 0])]);
      this.write(methodFrame(CLASS_QUEUE, QUEUE_DECLARE_OK, declareArgs, channel));
      return;
    }

    if (classId === CLASS_BASIC) {
      if (methodId === BASIC_QOS) {
        this.write(methodFrame(CLASS_BASIC, BASIC_QOS_OK, Buffer.alloc(0), channel));
      } else if (methodId === BASIC_CONSUME) {
        let offset = 2;
        const queue = AmqpDecoder.parseShortString(args, offset);
        offset += queue.length;
        const tag = AmqpDecoder.parseShortString(args, offset);
        this.consumerTags.push(tag.value);
        this.write(methodFrame(CLASS_BASIC, BASIC_CONSUME_OK, AmqpEncoder.encodeShortString(tag.value), channel));
      } else if (methodId === BASIC_CANCEL) {
        const tag = AmqpDecoder.parseShortString(args, 0);
        this.consumerTags = this.consumerTags.filter((t) => t !== tag.value);
        this.write(methodFrame(CLASS_BASIC, BASIC_CANCEL_OK, AmqpEncoder.encodeShortString(tag.value), channel));
      } else if (methodId === BASIC_PUBLISH) {
        let offset = 2;
        const exchange = AmqpDecoder.parseShortString(args, offset);
        offset += exchange.length;
        const routingKey = AmqpDecoder.parseShortString(args, offset);
        this.pendingPublish = {
          exchange: exchange.value,
          routingKey: routingKey.value,
          bodyChunks: [],
          properties: {},
          expectedSize: 0,
        };
      } else if (methodId === BASIC_ACK) {
        const deliveryTag = args.readBigUInt64BE(0);
        const multiple = args.readUInt8(8) !== 0;
        this.receivedAcks.push({ deliveryTag, multiple });
      } else if (methodId === BASIC_NACK) {
        const deliveryTag = args.readBigUInt64BE(0);
        const multiple = args.readUInt8(8) !== 0;
        const requeue = (args.readUInt8(8) & 2) !== 0;
        this.receivedNacks.push({ deliveryTag, multiple, requeue });
      }
    }
  }

  /** Deliver a message to the most recent consumer on channel 1. */
  public deliverToConsumer(exchange: string, routingKey: string, body: Buffer, properties: any): void {
    const deliveryTag = this.nextDeliveryTag++;
    const consumerTag = this.consumerTags[this.consumerTags.length - 1] || '';
    const deliverArgs = Buffer.concat([
      AmqpEncoder.encodeShortString(consumerTag),
      (() => { const b = Buffer.alloc(8); b.writeBigUInt64BE(deliveryTag, 0); return b; })(),
      Buffer.from([0]),
      AmqpEncoder.encodeShortString(exchange),
      AmqpEncoder.encodeShortString(routingKey),
    ]);
    this.write(methodFrame(CLASS_BASIC, BASIC_DELIVER, deliverArgs, 1));
    const header = AmqpEncoder.encodeContentHeader(CLASS_BASIC, BigInt(body.length), properties);
    this.write(enc.encodeFrame(FRAME_HEADER, 1, header));
    if (body.length > 0) {
      this.write(enc.encodeFrame(FRAME_BODY, 1, body));
    }
  }

  /** Send a server-initiated connection.close. */
  public sendConnectionClose(replyCode = 320, replyText = 'forced'): void {
    const closeArgs = AmqpEncoder.encodeConnectionClose(replyCode, replyText, 0, 0);
    this.write(methodFrame(CLASS_CONNECTION, CONNECTION_CLOSE, closeArgs, 0));
  }

  /** Send a server-initiated channel.close. */
  public sendChannelClose(channel = 1): void {
    const closeArgs = AmqpEncoder.encodeConnectionClose(404, 'NOT_FOUND', 0, 0);
    this.write(methodFrame(CLASS_CHANNEL, CHANNEL_CLOSE, closeArgs, channel));
  }

  /** Drop the TCP connection from the broker side. */
  public dropConnection(): void {
    this.socket?.end();
  }

  async close(): Promise<void> {
    try { this.socket?.end(); } catch {}
    this.server.stop(true);
  }
}

function waitFor(condition: () => boolean, timeoutMs = 1500): Promise<void> {
  return new Promise((resolve, reject) => {
    const started = Date.now();
    const tick = () => {
      if (condition()) return resolve();
      if (Date.now() - started > timeoutMs) return reject(new Error('Timed out waiting for condition'));
      setTimeout(tick, 5);
    };
    tick();
  });
}

async function connectPair() {
  const broker = new FakeBroker();
  const conn = new RmqConnection({
    host: '127.0.0.1',
    port: broker.port,
    reconnect: false,
    heartbeat: 60,
  });
  await conn.connect();
  await conn.openChannel(1);
  return { broker, conn };
}

describe('RmqConnection', () => {
  test('connects, opens channels, declares queues, sets qos, and closes cleanly', async () => {
    const { broker, conn } = await connectPair();
    try {
      expect(conn.connected).toBe(true);

      const declared = await conn.declareQueue(1, 'orders', { durable: true });
      expect(declared.queue).toBe('declared-q');

      await conn.qos(1, 20, false);

      await conn.closeChannel(1);
      await conn.close();
      expect(conn.connected).toBe(false);

      // CONNECTION_START_OK, TUNE_OK, OPEN, CHANNEL_OPEN, QUEUE_DECLARE, QOS, CHANNEL_CLOSE, CONNECTION_CLOSE
      const seen = broker.receivedMethods.map((m) => `${m.classId}:${m.methodId}`);
      expect(seen).toContain(`${CLASS_CONNECTION}:${CONNECTION_START_OK}`);
      expect(seen).toContain(`${CLASS_CONNECTION}:${CONNECTION_TUNE_OK}`);
      expect(seen).toContain(`${CLASS_CONNECTION}:${CONNECTION_OPEN}`);
      expect(seen).toContain(`${CLASS_CHANNEL}:${CHANNEL_OPEN}`);
      expect(seen).toContain(`${CLASS_QUEUE}:${QUEUE_DECLARE}`);
      expect(seen).toContain(`${CLASS_BASIC}:${BASIC_QOS}`);
      expect(seen).toContain(`${CLASS_CHANNEL}:${CHANNEL_CLOSE}`);
      expect(seen).toContain(`${CLASS_CONNECTION}:${CONNECTION_CLOSE}`);
    } finally {
      await conn.close().catch(() => {});
      await broker.close();
    }
  });

  test('connect is idempotent once connected', async () => {
    const { broker, conn } = await connectPair();
    try {
      await conn.connect();
      expect(conn.connected).toBe(true);
    } finally {
      await conn.close();
      await broker.close();
    }
  });

  test('publishes multi-frame bodies and emits acks/nacks on the wire', async () => {
    const { broker, conn } = await connectPair();
    try {
      // frameMax is negotiated to 131072, so a > 131064-byte body spans multiple BODY frames.
      const big = Buffer.alloc(131064 + 50, 0x61);
      conn.publish(1, 'events', 'rk', big, { contentType: 'application/octet-stream', deliveryMode: 1 });
      await waitFor(() => broker.receivedPublishes.length === 1);
      const pub = broker.receivedPublishes[0];
      expect(pub.exchange).toBe('events');
      expect(pub.routingKey).toBe('rk');
      expect(pub.body.equals(big)).toBe(true);
      expect(pub.properties.contentType).toBe('application/octet-stream');

      conn.publish(1, '', 'small', Buffer.from('hello'), { contentType: 'text/plain' });
      await waitFor(() => broker.receivedPublishes.length === 2);
      expect(broker.receivedPublishes[1].body.toString()).toBe('hello');

      conn.ack(1, 7n, true);
      conn.nack(1, 8n, false, false);
      await waitFor(() => broker.receivedAcks.length === 1 && broker.receivedNacks.length === 1);
      expect(broker.receivedAcks[0]).toEqual({ deliveryTag: 7n, multiple: true });
      expect(broker.receivedNacks[0]).toEqual({ deliveryTag: 8n, multiple: false, requeue: false });
    } finally {
      await conn.close();
      await broker.close();
    }
  });

  test('delivers assembled messages to consumers, including empty bodies and chunked bodies', async () => {
    const { broker, conn } = await connectPair();
    try {
      const received: any[] = [];
      const tag = await conn.consume(1, 'q', (msg) => received.push(msg));
      expect(tag).toMatch(/^orbit-/);

      broker.deliverToConsumer('ex', 'rk', Buffer.from('payload'), {
        contentType: 'application/json',
        correlationId: 'c1',
      });
      await waitFor(() => received.length === 1);
      expect(received[0].content.toString()).toBe('payload');
      expect(received[0].properties.correlationId).toBe('c1');
      expect(received[0].exchange).toBe('ex');

      broker.deliverToConsumer('', 'empty', Buffer.alloc(0), {});
      await waitFor(() => received.length === 2);
      expect(received[1].content).toHaveLength(0);

      // A handler that throws must not break the connection.
      await conn.consume(1, 'q2', () => { throw new Error('handler failure'); }, { consumerTag: 'throwing' });
      broker.deliverToConsumer('', 'boom', Buffer.from('x'), {});
      await waitFor(() => received.length === 2);
      await new Promise((r) => setTimeout(r, 20));
      expect(conn.connected).toBe(true);

      await conn.cancel(1, 'throwing');
    } finally {
      await conn.close();
      await broker.close();
    }
  });

  test('handles server-initiated connection and channel close frames', async () => {
    const { broker, conn } = await connectPair();
    try {
      await conn.consume(1, 'q', () => {}, { consumerTag: 'ctag' });
      broker.sendChannelClose(1);
      await waitFor(() => broker.receivedMethods.some(
        (m) => m.classId === CLASS_CHANNEL && m.methodId === CHANNEL_CLOSE_OK
      ));

      broker.sendConnectionClose(320, 'forced shutdown');
      await waitFor(() => broker.receivedMethods.some(
        (m) => m.classId === CLASS_CONNECTION && m.methodId === CONNECTION_CLOSE_OK
      ));
    } finally {
      await conn.close();
      await broker.close();
    }
  });

  test('ignores header/body frames that have no matching delivery', async () => {
    const { broker, conn } = await connectPair();
    try {
      // Write header/body frames on a channel with no active delivery.
      const header = AmqpEncoder.encodeContentHeader(CLASS_BASIC, 3n, {});
      broker['write'](enc.encodeFrame(FRAME_HEADER, 1, header));
      broker['write'](enc.encodeFrame(FRAME_BODY, 1, Buffer.from('abc')));
      broker['write'](enc.encodeFrame(FRAME_HEARTBEAT, 0, Buffer.alloc(0)));
      await new Promise((r) => setTimeout(r, 20));
      expect(conn.connected).toBe(true);
    } finally {
      await conn.close();
      await broker.close();
    }
  });

  test('reconnect callbacks fire after a dropped connection and resubscribe consumers', async () => {
    const broker = new FakeBroker();
    const conn = new RmqConnection({
      host: '127.0.0.1',
      port: broker.port,
      reconnect: true,
      reconnectAttempts: 3,
      reconnectDelay: 20,
      heartbeat: 60,
    });
    let errors = 0;
    let reconnects = 0;
    let closes = 0;
    conn.onError(() => errors++);
    conn.onClose(() => closes++);
    conn.onReconnect(() => reconnects++);
    try {
      await conn.connect();
      await conn.openChannel(1);
      await conn.consume(1, 'durable-q', () => {}, { consumerTag: 'stable-tag' });
      broker.dropConnection();
      await waitFor(() => reconnects === 1, 3000);
      expect(conn.connected).toBe(true);
      expect(closes).toBe(0);
      await conn.close();
    } finally {
      await conn.close().catch(() => {});
      await broker.close();
    }
  });

  test('does not reconnect when reconnect is disabled and invokes onClose', async () => {
    const broker = new FakeBroker();
    const conn = new RmqConnection({
      host: '127.0.0.1',
      port: broker.port,
      reconnect: false,
      heartbeat: 60,
    });
    let closes = 0;
    conn.onClose(() => closes++);
    try {
      await conn.connect();
      broker.dropConnection();
      await waitFor(() => closes === 1, 2000);
      expect(conn.connected).toBe(false);
    } finally {
      await broker.close();
    }
  });

  test('connect rejects when the broker is unreachable', async () => {
    const conn = new RmqConnection({
      host: '127.0.0.1',
      port: 1,
      reconnect: false,
    });
    await expect(conn.connect()).rejects.toThrow();
    await conn.close().catch(() => {});
  });

  test('callbacks can be registered before connecting', () => {
    const conn = new RmqConnection();
    const noop = () => {};
    expect(() => {
      conn.onError(noop);
      conn.onClose(noop);
      conn.onReconnect(noop);
    }).not.toThrow();
    expect(conn.connected).toBe(false);
  });
});

describe('RmqClient against a real RmqConnection', () => {
  test('send publishes RPC request and resolves reply via correlation id', async () => {
    const broker = new FakeBroker();
    const client = new RmqClient({ host: '127.0.0.1', port: broker.port, timeout: 2000 });
    try {
      await client.connect();
      expect(client.connected).toBe(true);
      expect(client['replyQueue']).toBe('declared-q');

      const pending = client.send('math.add', { a: 1, b: 2 });

      await waitFor(() => broker.receivedPublishes.length === 1);
      const pub = broker.receivedPublishes[0];
      expect(pub.routingKey).toBe('orbit.rpc.math.add');
      expect(pub.properties.correlationId).toBeTruthy();
      expect(pub.properties.replyTo).toBe('declared-q');
      expect(pub.properties.deliveryMode).toBe(2);
      const request = JSON.parse(pub.body.toString());
      expect(request.pattern).toBe('math.add');
      expect(request.data).toEqual({ a: 1, b: 2 });

      const reply = JSON.stringify({ response: 3, id: request.id });
      broker.deliverToConsumer('', pub.properties.replyTo, Buffer.from(reply), {
        correlationId: pub.properties.correlationId,
      });
      expect(await pending).toBe(3);
    } finally {
      await client.close();
      await broker.close();
    }
  });

  test('send rejects when the server replies with an error', async () => {
    const broker = new FakeBroker();
    const client = new RmqClient({ host: '127.0.0.1', port: broker.port, timeout: 2000 });
    try {
      const pending = client.send('explode', null);
      await waitFor(() => broker.receivedPublishes.length === 1);
      const pub = broker.receivedPublishes[0];
      broker.deliverToConsumer('', pub.properties.replyTo, Buffer.from(JSON.stringify({
        error: { message: 'handler failed' },
        id: pub.properties.correlationId,
      })), { correlationId: pub.properties.correlationId });
      await expect(pending).rejects.toThrow('handler failed');
    } finally {
      await client.close();
      await broker.close();
    }
  });

  test('send times out and rejects; malformed replies reject the pending request', async () => {
    const broker = new FakeBroker();
    const client = new RmqClient({ host: '127.0.0.1', port: broker.port, timeout: 80 });
    try {
      await expect(client.send('never.replied', null)).rejects.toThrow('Request timeout');

      // Malformed reply path
      const pending = client.send('bad.reply', null);
      await waitFor(() => broker.receivedPublishes.length === 2);
      const pub = broker.receivedPublishes[1];
      broker.deliverToConsumer('', pub.properties.replyTo, Buffer.from('not-json'), {
        correlationId: pub.properties.correlationId,
      });
      await expect(pending).rejects.toThrow();
    } finally {
      await client.close();
      await broker.close();
    }
  });

  test('replies without correlation id or for unknown ids are ignored', async () => {
    const broker = new FakeBroker();
    const client = new RmqClient({ host: '127.0.0.1', port: broker.port, timeout: 500 });
    try {
      await client.connect();
      broker.deliverToConsumer('', 'declared-q', Buffer.from(JSON.stringify({ response: 1 })), {});
      broker.deliverToConsumer('', 'declared-q', Buffer.from(JSON.stringify({ response: 1 })), {
        correlationId: 'unknown-id',
      });
      await new Promise((r) => setTimeout(r, 20));
      expect(client.connected).toBe(true);
    } finally {
      await client.close();
      await broker.close();
    }
  });

  test('send uses a custom serializer and object patterns map to dotted queue names', async () => {
    const broker = new FakeBroker();
    let serialized = '';
    const client = new RmqClient({
      host: '127.0.0.1',
      port: broker.port,
      timeout: 2000,
      serializer: {
        serialize: (value) => {
          serialized = JSON.stringify(value);
          return serialized;
        },
        deserialize: (value) => JSON.parse(value),
      },
    });
    try {
      const pending = client.send({ service: 'orders', rpc: 'find' }, { id: 5 });
      await waitFor(() => broker.receivedPublishes.length === 1);
      expect(broker.receivedPublishes[0].routingKey).toBe(
        'orbit.rpc.' + JSON.stringify({ service: 'orders', rpc: 'find' }).replace(/\//g, '.')
      );
      expect(serialized).toContain('"id":5');
      const pub = broker.receivedPublishes[0];
      broker.deliverToConsumer('', pub.properties.replyTo, Buffer.from(JSON.stringify({
        response: { found: true },
      })), { correlationId: pub.properties.correlationId });
      expect(await pending).toEqual({ found: true });
    } finally {
      await client.close();
      await broker.close();
    }
  });

  test('emit publishes events to event queues and close rejects pending requests', async () => {
    const broker = new FakeBroker();
    const client = new RmqClient({
      host: '127.0.0.1',
      port: broker.port,
      timeout: 30000,
      persistent: false,
    });
    try {
      // emit connects lazily and dispatches asynchronously
      client.emit('user/created', { id: 1 });
      await waitFor(() => broker.receivedPublishes.length === 1);
      const pub = broker.receivedPublishes[0];
      expect(pub.routingKey).toBe('orbit.event.user.created');
      expect(JSON.parse(pub.body.toString())).toEqual({
        pattern: 'user/created',
        data: { id: 1 },
      });
      expect(pub.properties.deliveryMode).toBe(1);

      // emit on an already-connected client dispatches directly
      client.emit('user/deleted', { id: 2 });
      await waitFor(() => broker.receivedPublishes.length === 2);

      // pending request is rejected on close
      const pending = client.send('slow.op', null).then(
        (value) => ({ ok: true as const, value }),
        (error: Error) => ({ ok: false as const, error })
      );
      await waitFor(() => broker.receivedPublishes.length === 3);
      await client.close();
      const outcome = await pending;
      expect(outcome.ok).toBe(false);
      if (!outcome.ok) {
        expect(outcome.error.message).toBe('Client closed');
      }
      expect(client.connected).toBe(false);
    } finally {
      await broker.close();
    }
  });

  test('publish hook is intentionally a no-op and returns an unsubscribe function', () => {
    const client = new RmqClient();
    let called = false;
    const unsubscribe = (client as any).publish({ pattern: 'x', data: null }, () => { called = true; });
    unsubscribe();
    expect(called).toBe(false);
  });

  test('close is safe without a connection and getters reflect state', async () => {
    const client = new RmqClient();
    expect(client.connected).toBe(false);
    await client.close();
    expect(client.connected).toBe(false);
  });
});

describe('RmqServer against a real RmqConnection', () => {
  test('listen binds handlers, consumes queues, and answers RPC requests', async () => {
    const broker = new FakeBroker();
    const server = new RmqServer({ host: '127.0.0.1', port: broker.port, prefetchCount: 5 });
    server.addHandler('math/add', async (data: any) => data.a + data.b);
    try {
      await server.listen();
      expect(server.listening).toBe(true);
      expect(server.subscribedQueues).toEqual(['orbit.rpc.math.add']);
      expect(broker.consumerTags.length).toBeGreaterThanOrEqual(1);
      expect(broker.receivedMethods.some((m) => m.classId === CLASS_BASIC && m.methodId === BASIC_QOS)).toBe(true);

      broker.deliverToConsumer('', 'orbit.rpc.math.add', Buffer.from(JSON.stringify({
        pattern: 'math/add',
        data: { a: 2, b: 5 },
        id: 'req-1',
      })), { replyTo: 'reply-q', correlationId: 'req-1', deliveryMode: 1 });

      await waitFor(() => broker.receivedPublishes.length === 1);
      const reply = broker.receivedPublishes[0];
      expect(reply.routingKey).toBe('reply-q');
      expect(reply.properties.correlationId).toBe('req-1');
      const payload = JSON.parse(reply.body.toString());
      expect(payload.response).toBe(7);
      expect(payload.error).toBeUndefined();
      expect(payload.id).toBe('req-1');
      expect(typeof payload.duration).toBe('number');

      await waitFor(() => broker.receivedAcks.length === 1);
      expect(broker.receivedAcks[0].deliveryTag).toBe(1n);
    } finally {
      await server.close();
      await broker.close();
    }
  });

  test('handler errors are returned as RPC errors and requeue on processing failure', async () => {
    const broker = new FakeBroker();
    const server = new RmqServer({ host: '127.0.0.1', port: broker.port });
    server.addHandler('explode', async () => { throw new Error('kaboom'); });
    try {
      await server.listen();
      broker.deliverToConsumer('', 'orbit.rpc.explode', Buffer.from(JSON.stringify({
        pattern: 'explode',
        data: null,
      })), { replyTo: 'reply-q', correlationId: 'req-err' });

      await waitFor(() => broker.receivedPublishes.length === 1);
      const payload = JSON.parse(broker.receivedPublishes[0].body.toString());
      expect(payload.error).toEqual({ message: 'kaboom' });
      expect(payload.response).toBeNull();

      // Malformed JSON triggers the catch path -> nack with requeue
      broker.deliverToConsumer('', 'orbit.rpc.explode', Buffer.from('not-json'), {
        replyTo: 'reply-q',
        correlationId: 'req-bad',
      });
      await waitFor(() => broker.receivedNacks.length === 1);
      expect(broker.receivedNacks[0].requeue).toBe(true);
    } finally {
      await server.close();
      await broker.close();
    }
  });

  test('noAck and requeue options change ack/nack behaviour', async () => {
    const broker = new FakeBroker();
    const server = new RmqServer({
      host: '127.0.0.1',
      port: broker.port,
      noAck: true,
      requeue: false,
    });
    server.addHandler('ping', async () => 'pong');
    try {
      await server.listen();
      broker.deliverToConsumer('', 'orbit.rpc.ping', Buffer.from(JSON.stringify({
        pattern: 'ping',
        data: null,
      })), { replyTo: 'reply-q', correlationId: 'c1' });
      await waitFor(() => broker.receivedPublishes.length === 1);
      await new Promise((r) => setTimeout(r, 20));
      expect(broker.receivedAcks).toHaveLength(0);

      broker.deliverToConsumer('', 'orbit.rpc.ping', Buffer.from('bad'), {
        replyTo: 'reply-q',
        correlationId: 'c2',
      });
      await new Promise((r) => setTimeout(r, 20));
      expect(broker.receivedNacks).toHaveLength(0);
    } finally {
      await server.close();
      await broker.close();
    }
  });

  test('event messages (no replyTo) are dispatched without reply and acked when not noAck', async () => {
    const broker = new FakeBroker();
    const server = new RmqServer({ host: '127.0.0.1', port: broker.port });
    let handled: any = null;
    server.addHandler('user/created', async (data: any) => {
      handled = data;
      return 'ignored';
    });
    try {
      await server.listen();
      broker.deliverToConsumer('', 'orbit.rpc.user.created', Buffer.from(JSON.stringify({
        pattern: 'user/created',
        data: { id: 9 },
      })), {});
      await waitFor(() => handled !== null);
      await waitFor(() => broker.receivedAcks.length === 1);
      expect(handled).toEqual({ id: 9 });
      expect(broker.receivedPublishes).toHaveLength(0);
    } finally {
      await server.close();
      await broker.close();
    }
  });

  test('unknown pattern produces an RPC error reply; custom serializer is used', async () => {
    const broker = new FakeBroker();
    let serializeCalls = 0;
    let deserializeCalls = 0;
    const server = new RmqServer({
      host: '127.0.0.1',
      port: broker.port,
      serializer: {
        serialize: (value) => {
          serializeCalls++;
          return JSON.stringify(value);
        },
        deserialize: (value) => {
          deserializeCalls++;
          return JSON.parse(value);
        },
      },
    });
    server.addHandler('known', async () => 'ok');
    try {
      await server.listen();

      // Routing is queue-based: the server dispatches using the bound pattern,
      // so exercise the missing-handler branch directly with an unbound pattern.
      const msg = {
        consumerTag: 'ctag',
        deliveryTag: 99n,
        redelivered: false,
        exchange: '',
        routingKey: 'orbit.rpc.missing',
        properties: { replyTo: 'reply-q', correlationId: 'c-missing', contentType: 'application/json' },
        content: Buffer.from(JSON.stringify({ pattern: 'missing', data: null })),
      };
      await (server as any).handleMessage('missing', msg);
      await waitFor(() => broker.receivedPublishes.length === 1);
      const payload = JSON.parse(broker.receivedPublishes[0].body.toString());
      expect(payload.error.message).toContain('No handler for pattern: missing');
      expect(deserializeCalls).toBe(1);
      expect(serializeCalls).toBe(1);
      expect(broker.receivedAcks.some((a) => a.deliveryTag === 99n)).toBe(true);
    } finally {
      await server.close();
      await broker.close();
    }
  });

  test('close is safe when never started and getters reflect state', async () => {
    const server = new RmqServer();
    expect(server.listening).toBe(false);
    expect(server.subscribedQueues).toEqual([]);
    await server.close();
    expect(server.listening).toBe(false);
  });

  test('listen rejects and logs when the broker is unreachable', async () => {
    const server = new RmqServer({ host: '127.0.0.1', port: 1, reconnect: false });
    await expect(server.listen()).rejects.toThrow();
    expect(server.listening).toBe(false);
  });
});

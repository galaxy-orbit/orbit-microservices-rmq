import { describe, test, expect } from 'bun:test';
import {
  AmqpEncoder,
  AmqpDecoder,
  AMQP_PROTOCOL_HEADER,
  FRAME_METHOD,
  FRAME_HEADER,
  FRAME_BODY,
  FRAME_HEARTBEAT,
  FRAME_END,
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
  BASIC_CONSUME,
  BASIC_CONSUME_OK,
  BASIC_PUBLISH,
  BASIC_DELIVER,
  BASIC_ACK,
  BASIC_NACK,
  type BasicProperties,
} from './amqp-protocol';

describe('AmqpEncoder — field values', () => {
  test('strings, integers, doubles, booleans, nested tables, nulls, arrays', () => {
    const double = AmqpEncoder.encodeFieldValue(1.5);
    expect(double[0]).toBe(0x64);
    expect(double.readDoubleBE(1)).toBe(1.5);

    const int = AmqpEncoder.encodeFieldValue(-42);
    expect(int[0]).toBe(0x49);
    expect(int.readInt32BE(1)).toBe(-42);

    const nested = AmqpEncoder.encodeFieldValue({ a: 1, b: 'x' });
    expect(nested[0]).toBe(0x46);
    expect(AmqpDecoder.parseTable(nested.subarray(1), 0).value).toEqual({ a: 1, b: 'x' });

    expect(AmqpEncoder.encodeFieldValue(undefined)[0]).toBe(0x56);
    // Arrays have no dedicated encoding and fall back to void
    expect(AmqpEncoder.encodeFieldValue([1, 2])[0]).toBe(0x56);
  });

  test('encodeTable handles empty tables and unicode keys/values', () => {
    const empty = AmqpEncoder.encodeTable({});
    expect(empty.readUInt32BE(0)).toBe(0);
    const parsedEmpty = AmqpDecoder.parseTable(empty, 0);
    expect(parsedEmpty.value).toEqual({});
    expect(parsedEmpty.length).toBe(4);

    const table = { 'ключ': 'значение', emoji: '✓' };
    const decoded = AmqpDecoder.parseTable(AmqpEncoder.encodeTable(table), 0);
    expect(decoded.value).toEqual(table);
  });
});

describe('AmqpEncoder — connection negotiation payloads', () => {
  test('encodeConnectionStartOk round-trips via decoder parse', () => {
    const args = AmqpEncoder.encodeConnectionStartOk(
      { product: 'Orbit', capabilities: { confirms: true } },
      'PLAIN',
      '\x00guest\x00guest',
      'en_US'
    );
    const props = AmqpDecoder.parseTable(args, 0);
    expect(props.value.product).toBe('Orbit');
    expect(props.value.capabilities).toEqual({ confirms: true });
    const mech = AmqpDecoder.parseShortString(args, props.length);
    expect(mech.value).toBe('PLAIN');
    const resp = AmqpDecoder.parseLongString(args, props.length + mech.length);
    expect(resp.value).toBe('\x00guest\x00guest');
    const locale = AmqpDecoder.parseShortString(args, props.length + mech.length + resp.length);
    expect(locale.value).toBe('en_US');
  });

  test('encodeConnectionTuneOk and parseConnectionTune round-trip', () => {
    const args = AmqpEncoder.encodeConnectionTuneOk(2047, 131072, 60);
    expect(AmqpDecoder.parseConnectionTune(args)).toEqual({
      channelMax: 2047,
      frameMax: 131072,
      heartbeat: 60,
    });
  });

  test('encodeConnectionOpen appends reserved flags and vhost', () => {
    const args = AmqpEncoder.encodeConnectionOpen('/prod');
    const vhost = AmqpDecoder.parseShortString(args, 0);
    expect(vhost.value).toBe('/prod');
    expect(args.subarray(vhost.length)).toEqual(Buffer.from([0, 0]));

    const openChannel = AmqpEncoder.encodeChannelOpen();
    expect(openChannel).toEqual(Buffer.from([0]));
  });

  test('encodeConnectionClose and channel close variants round-trip', () => {
    const args = AmqpEncoder.encodeConnectionClose(320, 'CONNECTION_FORCED', 10, 40);
    expect(AmqpDecoder.parseConnectionClose(args)).toEqual({
      replyCode: 320,
      replyText: 'CONNECTION_FORCED',
      classId: 10,
      methodId: 40,
    });
    expect(AmqpEncoder.encodeChannelClose(200, 'Normal', 0, 0))
      .toEqual(AmqpEncoder.encodeConnectionClose(200, 'Normal', 0, 0));
    expect(AmqpEncoder.encodeConnectionCloseOk()).toHaveLength(0);
    expect(AmqpEncoder.encodeChannelCloseOk()).toHaveLength(0);
  });
});

describe('AmqpEncoder — queue/basic methods', () => {
  test('encodeQueueDeclare encodes flags and args table', () => {
    const args = AmqpEncoder.encodeQueueDeclare('tasks', false, true, false, true, false, { 'x-max-priority': 5 });
    expect(args.readUInt16BE(0)).toBe(0);
    const queue = AmqpDecoder.parseShortString(args, 2);
    expect(queue.value).toBe('tasks');
    const flags = args.readUInt8(2 + queue.length);
    expect(flags).toBe(2 | 8);
    const table = AmqpDecoder.parseTable(args, 2 + queue.length + 1);
    expect(table.value).toEqual({ 'x-max-priority': 5 });

    const allFlags = AmqpEncoder.encodeQueueDeclare('q', true, true, true, true, true, {});
    const q2 = AmqpDecoder.parseShortString(allFlags, 2);
    expect(allFlags.readUInt8(2 + q2.length)).toBe(1 | 2 | 4 | 8 | 16);
  });

  test('encodeBasicQos encodes prefetch size/count and global flag', () => {
    const args = AmqpEncoder.encodeBasicQos(0, 25, true);
    expect(args.length).toBe(7);
    expect(args.readUInt32BE(0)).toBe(0);
    expect(args.readUInt16BE(4)).toBe(25);
    expect(args.readUInt8(6)).toBe(1);
    expect(AmqpEncoder.encodeBasicQos(1024, 10, false)[6]).toBe(0);
  });

  test('encodeBasicConsume encodes queue, tag, flags, args', () => {
    const args = AmqpEncoder.encodeBasicConsume('tasks', 'ctag', true, true, false, true, { priority: 10 });
    expect(args.readUInt16BE(0)).toBe(0);
    const queue = AmqpDecoder.parseShortString(args, 2);
    expect(queue.value).toBe('tasks');
    const tag = AmqpDecoder.parseShortString(args, 2 + queue.length);
    expect(tag.value).toBe('ctag');
    const flagsOffset = 2 + queue.length + tag.length;
    expect(args.readUInt8(flagsOffset)).toBe(1 | 2 | 8);
    expect(AmqpDecoder.parseTable(args, flagsOffset + 1).value).toEqual({ priority: 10 });
  });

  test('encodeBasicPublish encodes exchange, routing key, flags', () => {
    const args = AmqpEncoder.encodeBasicPublish('events', 'user.created', true, true);
    expect(args.readUInt16BE(0)).toBe(0);
    const ex = AmqpDecoder.parseShortString(args, 2);
    expect(ex.value).toBe('events');
    const rk = AmqpDecoder.parseShortString(args, 2 + ex.length);
    expect(rk.value).toBe('user.created');
    expect(args.readUInt8(2 + ex.length + rk.length)).toBe(3);
  });

  test('encodeBasicAck / Nack / Cancel', () => {
    const ack = AmqpEncoder.encodeBasicAck(123n, true);
    expect(ack.readBigUInt64BE(0)).toBe(123n);
    expect(ack.readUInt8(8)).toBe(1);

    const nack = AmqpEncoder.encodeBasicNack(9n, true, false);
    expect(nack.readBigUInt64BE(0)).toBe(9n);
    expect(nack.readUInt8(8)).toBe(1);
    expect(AmqpEncoder.encodeBasicNack(9n, false, true).readUInt8(8)).toBe(2);

    const cancel = AmqpEncoder.encodeBasicCancel('ctag', true);
    const tag = AmqpDecoder.parseShortString(cancel, 0);
    expect(tag.value).toBe('ctag');
    expect(cancel.readUInt8(tag.length)).toBe(1);
  });
});

describe('Content header encoding and decoding', () => {
  test('all properties round-trip through parseContentHeader', () => {
    const properties: BasicProperties = {
      contentType: 'application/json',
      contentEncoding: 'utf-8',
      headers: { trace: 'abc', retries: 2, ok: true, nested: { a: 1 } },
      deliveryMode: 2,
      priority: 5,
      correlationId: 'corr-1',
      replyTo: 'reply-q',
      expiration: '60000',
      messageId: 'msg-1',
      timestamp: 1700000000,
      type: 'order.created',
      userId: 'guest',
      appId: 'orbit',
    };
    const encoded = AmqpEncoder.encodeContentHeader(CLASS_BASIC, 42n, properties);
    const decoded = AmqpDecoder.parseContentHeader(encoded);
    expect(decoded.classId).toBe(CLASS_BASIC);
    expect(decoded.weight).toBe(0);
    expect(decoded.bodySize).toBe(42n);
    expect(decoded.properties).toEqual(properties);
  });

  test('empty properties produce a zero flag header', () => {
    const encoded = AmqpEncoder.encodeContentHeader(CLASS_BASIC, 0n, {});
    const decoded = AmqpDecoder.parseContentHeader(encoded);
    expect(decoded.propertyFlags).toBe(0);
    expect(decoded.properties).toEqual({});
    expect(decoded.bodySize).toBe(0n);
  });

  test('partial properties set only their flags', () => {
    const encoded = AmqpEncoder.encodeContentHeader(CLASS_BASIC, 1n, {
      contentType: 'text/plain',
      deliveryMode: 1,
    });
    const decoded = AmqpDecoder.parseContentHeader(encoded);
    expect(decoded.propertyFlags).toBe(0x8000 | 0x1000);
    expect(decoded.properties).toEqual({ contentType: 'text/plain', deliveryMode: 1 });
  });
});

describe('AmqpDecoder — method parsers', () => {
  test('parseMethod on too-short payload throws', () => {
    expect(() => AmqpDecoder.parseMethod(Buffer.from([0x00, 0x0a]))).toThrow();
  });

  test('parseConnectionStart parses version, properties, mechanisms, locales', () => {
    const props = AmqpEncoder.encodeTable({ product: 'RabbitMQ' });
    const args = Buffer.concat([
      Buffer.from([0, 9]),
      props,
      AmqpEncoder.encodeLongString('PLAIN AMQPLAIN'),
      AmqpEncoder.encodeLongString('en_US'),
    ]);
    const parsed = AmqpDecoder.parseConnectionStart(args);
    expect(parsed.versionMajor).toBe(0);
    expect(parsed.versionMinor).toBe(9);
    expect(parsed.serverProperties).toEqual({ product: 'RabbitMQ' });
    expect(parsed.mechanisms).toBe('PLAIN AMQPLAIN');
    expect(parsed.locales).toBe('en_US');
  });

  test('parseQueueDeclareOk and parseBasicConsumeOk', () => {
    const queueArgs = Buffer.concat([
      AmqpEncoder.encodeShortString('orders'),
      Buffer.from([0, 0, 0, 7]),
      Buffer.from([0, 0, 0, 2]),
    ]);
    expect(AmqpDecoder.parseQueueDeclareOk(queueArgs)).toEqual({
      queue: 'orders',
      messageCount: 7,
      consumerCount: 2,
    });
    expect(AmqpDecoder.parseBasicConsumeOk(AmqpEncoder.encodeShortString('tag-1'))).toEqual({
      consumerTag: 'tag-1',
    });
  });

  test('parseBasicDeliver parses tag, delivery tag, redelivered, exchange, routing key', () => {
    const args = Buffer.concat([
      AmqpEncoder.encodeShortString('ctag'),
      Buffer.from([0, 0, 0, 0, 0, 0, 0, 5]),
      Buffer.from([1]),
      AmqpEncoder.encodeShortString('events'),
      AmqpEncoder.encodeShortString('a.b.c'),
    ]);
    expect(AmqpDecoder.parseBasicDeliver(args)).toEqual({
      consumerTag: 'ctag',
      deliveryTag: 5n,
      redelivered: true,
      exchange: 'events',
      routingKey: 'a.b.c',
    });
  });

  test('parseFieldValue decodes all supported types', () => {
    const cases: { bytes: Buffer; expected: any }[] = [
      { bytes: Buffer.from([0x74, 1]), expected: true },
      { bytes: Buffer.from([0x62, 0xff]), expected: -1 },
      { bytes: Buffer.from([0x42, 0xff]), expected: 255 },
      { bytes: Buffer.from([0x73, 0xff, 0xfe]), expected: -2 },
      { bytes: Buffer.from([0x75, 0xff, 0xfe]), expected: 65534 },
      { bytes: Buffer.from([0x49, 0xff, 0xff, 0xff, 0xfe]), expected: -2 },
      { bytes: Buffer.from([0x69, 0xff, 0xff, 0xff, 0xfe]), expected: 4294967294 },
      { bytes: Buffer.from([0x66, 0x3f, 0x80, 0x00, 0x00]), expected: 1 },
      { bytes: Buffer.from([0x56]), expected: null },
      { bytes: Buffer.from([0x7a]), expected: null }, // unknown type falls back to null
    ];
    for (const { bytes, expected } of cases) {
      const result = AmqpDecoder.parseFieldValue(bytes, 0);
      expect(result.value).toBe(expected);
      expect(result.length).toBe(bytes.length);
    }

    const longInt = Buffer.alloc(9);
    longInt[0] = 0x6c;
    longInt.writeBigInt64BE(1234567890123n, 1);
    expect(AmqpDecoder.parseFieldValue(longInt, 0).value).toBe(1234567890123n);
    expect(AmqpDecoder.parseFieldValue(longInt, 0).length).toBe(9);
  });
});

describe('AmqpDecoder — framing edge cases', () => {
  test('multiple frames split across arbitrary byte boundaries', () => {
    const frames = [
      AmqpEncoder.encodeFrame(FRAME_METHOD, 1, Buffer.from([1, 2, 3])),
      AmqpEncoder.encodeFrame(FRAME_HEADER, 1, Buffer.from([4, 5])),
      AmqpEncoder.encodeFrame(FRAME_BODY, 1, Buffer.from([6, 7, 8, 9])),
      AmqpEncoder.encodeFrame(FRAME_HEARTBEAT, 0, Buffer.alloc(0)),
    ];
    const stream = Buffer.concat(frames);
    const decoder = new AmqpDecoder();
    const parsed: any[] = [];
    for (let i = 0; i < stream.length; i++) {
      decoder.append(stream.subarray(i, i + 1));
      parsed.push(...decoder.parseFrames());
    }
    expect(parsed.map((f) => f.type)).toEqual([FRAME_METHOD, FRAME_HEADER, FRAME_BODY, FRAME_HEARTBEAT]);
    expect(parsed.map((f) => f.channel)).toEqual([1, 1, 1, 0]);
    expect(parsed[2].payload).toEqual(Buffer.from([6, 7, 8, 9]));
    expect(parsed[3].payload).toHaveLength(0);
  });

  test('zero-length payload frame and trailing partial frame', () => {
    const decoder = new AmqpDecoder();
    const empty = AmqpEncoder.encodeFrame(FRAME_HEARTBEAT, 0, Buffer.alloc(0));
    decoder.append(Buffer.concat([empty, empty.subarray(0, 4)]));
    const frames = [...decoder.parseFrames()];
    expect(frames).toHaveLength(1);
    expect(frames[0].payload).toHaveLength(0);
  });

  test('frame end marker is validated at the exact payload boundary', () => {
    const frame = AmqpEncoder.encodeFrame(FRAME_METHOD, 0, Buffer.from([0, 10, 0, 10]));
    frame[7 + 4] = 0x00;
    const decoder = new AmqpDecoder();
    decoder.append(frame);
    expect(() => [...decoder.parseFrames()]).toThrow('Invalid frame end marker: 0');
  });
});

describe('AMQP constants', () => {
  test('expose protocol identifiers', () => {
    expect(AMQP_PROTOCOL_HEADER).toEqual(Buffer.from([0x41, 0x4d, 0x51, 0x50, 0x00, 0x00, 0x09, 0x01]));
    expect(FRAME_END).toBe(0xce);
    expect([CLASS_CONNECTION, CLASS_CHANNEL, CLASS_QUEUE, CLASS_BASIC]).toEqual([10, 20, 50, 60]);
    expect(CONNECTION_START).toBe(10);
    expect(CONNECTION_START_OK).toBe(11);
    expect(CONNECTION_TUNE).toBe(30);
    expect(CONNECTION_TUNE_OK).toBe(31);
    expect(CONNECTION_OPEN).toBe(40);
    expect(CONNECTION_OPEN_OK).toBe(41);
    expect(CONNECTION_CLOSE).toBe(50);
    expect(CONNECTION_CLOSE_OK).toBe(51);
    expect(CHANNEL_OPEN).toBe(10);
    expect(CHANNEL_OPEN_OK).toBe(11);
    expect(CHANNEL_CLOSE).toBe(40);
    expect(CHANNEL_CLOSE_OK).toBe(41);
    expect(QUEUE_DECLARE).toBe(10);
    expect(QUEUE_DECLARE_OK).toBe(11);
    expect(BASIC_QOS).toBe(10);
    expect(BASIC_CONSUME).toBe(20);
    expect(BASIC_CONSUME_OK).toBe(21);
    expect(BASIC_PUBLISH).toBe(40);
    expect(BASIC_DELIVER).toBe(60);
    expect(BASIC_ACK).toBe(80);
    expect(BASIC_NACK).toBe(120);
  });
});

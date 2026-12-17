import { describe, test, expect } from 'bun:test';
import { sseResponse, formatMessage, SseHub, type SseMessage } from './sse';
import { Sse, SSE_METADATA, SSE_ROUTE_PATH_METADATA, SSE_ROUTE_METHOD_METADATA } from './sse.controller';

describe('sse formatMessage', () => {
  test('data only', () => {
    expect(formatMessage({ data: 'hi' })).toBe('data: hi\n\n');
  });

  test('event + id + retry', () => {
    const out = formatMessage({ event: 'tick', data: '1', id: '42', retry: 5000 });
    expect(out).toContain('event: tick\n');
    expect(out).toContain('id: 42\n');
    expect(out).toContain('retry: 5000\n');
    expect(out).toContain('data: 1\n');
  });

  test('object data is JSON encoded', () => {
    const out = formatMessage({ data: { a: 1 } });
    expect(out).toContain('data: {"a":1}\n');
  });

  test('multiline data splits into data lines', () => {
    const out = formatMessage({ data: 'line1\nline2' });
    expect(out).toContain('data: line1\n');
    expect(out).toContain('data: line2\n');
  });
});

describe('sseResponse', () => {
  test('streams messages as event-stream', async () => {
    async function* source(): AsyncGenerator<SseMessage> {
      yield { event: 'greet', data: { msg: 'hello' } };
      yield { data: 'bye' };
    }
    const res = sseResponse(source());
    expect(res.headers.get('content-type')).toBe('text/event-stream');
    expect(res.headers.get('cache-control')).toContain('no-cache');
    const body = await res.text();
    expect(body).toContain('event: greet\n');
    expect(body).toContain('data: {"msg":"hello"}\n');
    expect(body).toContain('data: bye\n');
  });

  test('custom headers are merged', async () => {
    async function* source(): AsyncGenerator<SseMessage> {
      yield { data: 'x' };
    }
    const res = sseResponse(source(), { headers: { 'X-Custom': 'yes' } });
    expect(res.headers.get('x-custom')).toBe('yes');
    await res.text();
  });
});

describe('SseHub', () => {
  test('broadcast reaches subscribers, unsubscribe works', async () => {
    const hub = new SseHub();
    const received: any[] = [];
    const unsub = hub.subscribe((m) => received.push(m.data));
    hub.broadcast({ data: 'a' });
    unsub();
    hub.broadcast({ data: 'b' });
    expect(received).toEqual(['a']);
    expect(hub.subscriberCount()).toBe(0);
  });
});


describe('@Sse decorator', () => {
  test('sets SSE metadata and GET route metadata so core discovers the handler', () => {
    class EventsController {
      @Sse('events')
      stream() {}
    }

    const proto = EventsController.prototype;
    expect(Reflect.getMetadata(SSE_METADATA, proto, 'stream')).toEqual({ path: 'events' });
    expect(Reflect.getMetadata('orbit:sse', proto, 'stream')).toEqual({ path: 'events' });
    expect(Reflect.getMetadata(SSE_ROUTE_PATH_METADATA, proto, 'stream')).toBe('events');
    expect(Reflect.getMetadata(SSE_ROUTE_METHOD_METADATA, proto, 'stream')).toBe('GET');
  });
});

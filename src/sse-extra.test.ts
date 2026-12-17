import { describe, test, expect } from 'bun:test';
import { sseResponse, formatMessage, SseHub, type SseMessage } from './sse';

/** Read SSE frames from a Response until predicate or timeout. */
async function readUntil(response: Response, predicate: (text: string) => boolean, timeoutMs = 1000): Promise<string> {
  const reader = response.body!.getReader();
  const decoder = new TextDecoder();
  let text = '';
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const { value, done } = await Promise.race([
      reader.read(),
      new Promise<{ value?: undefined; done: true }>((resolve) => setTimeout(() => resolve({ done: true }), 25)),
    ]);
    if (value) text += decoder.decode(value, { stream: true });
    if (predicate(text)) {
      reader.cancel().catch(() => {});
      return text;
    }
    if (done && !value) break;
  }
  reader.cancel().catch(() => {});
  return text;
}

describe('sseResponse additional behaviour', () => {
  test('supports synchronous iterables', async () => {
    const res = sseResponse([{ data: 'a' }, { event: 'e', data: { b: 1 } }]);
    const body = await res.text();
    expect(body).toContain(': connected\n\n');
    expect(body).toContain('data: a\n\n');
    expect(body).toContain('event: e\ndata: {"b":1}\n\n');
  });

  test('closes cleanly and calls iterator.return() when the source throws', async () => {
    let returned = false;
    const source: AsyncIterable<SseMessage> = {
      [Symbol.asyncIterator]() {
        return {
          next: async () => { throw new Error('source boom'); },
          return: async () => { returned = true; return { value: undefined as any, done: true }; },
        };
      },
    };
    const res = sseResponse(source);
    const body = await res.text();
    expect(body).toBe(': connected\n\n');
    expect(returned).toBe(true);
  });

  test('client cancel propagates return() to the source iterator', async () => {
    let returned = false;
    const source: AsyncIterable<SseMessage> = {
      [Symbol.asyncIterator]() {
        return {
          next: () => new Promise(() => {}),
          return: async () => { returned = true; return { value: undefined as any, done: true }; },
        };
      },
    };
    const res = sseResponse(source);
    const reader = res.body!.getReader();
    await reader.read(); // ': connected'
    await reader.cancel();
    await new Promise((r) => setTimeout(r, 10));
    expect(returned).toBe(true);
  });

  test('formatMessage handles null/undefined/number data and multiline objects', () => {
    expect(formatMessage({ data: null })).toBe('data: null\n\n');
    expect(formatMessage({ data: 42 })).toBe('data: 42\n\n');
    expect(formatMessage({ data: 'a\nb\nc', id: '1' })).toBe('id: 1\ndata: a\ndata: b\ndata: c\n\n');
    expect(formatMessage({ data: 'x', retry: 0 })).toBe('retry: 0\ndata: x\n\n');
  });
});

describe('SseHub.stream', () => {
  test('queues messages broadcast before the client reads and between reads', async () => {
    const hub = new SseHub();
    const res = hub.stream();
    expect(hub.subscriberCount()).toBe(1);
    expect(res.headers.get('content-type')).toBe('text/event-stream');

    hub.broadcast({ event: 'first', data: { n: 1 } });
    hub.broadcast({ data: 'second' });

    const text = await readUntil(res, (t) => t.includes('data: second'));
    expect(text).toContain('event: first\ndata: {"n":1}\n\n');
    expect(text).toContain('data: second\n\n');
  });

  test('multiple concurrent clients each receive every broadcast', async () => {
    const hub = new SseHub();
    const a = hub.stream();
    const b = hub.stream();
    expect(hub.subscriberCount()).toBe(2);
    hub.broadcast({ data: 'shared' });

    const [textA, textB] = await Promise.all([
      readUntil(a, (t) => t.includes('shared')),
      readUntil(b, (t) => t.includes('shared')),
    ]);
    expect(textA).toContain('data: shared');
    expect(textB).toContain('data: shared');
    (a as any).__unsubscribe();
    (b as any).__unsubscribe();
    expect(hub.subscriberCount()).toBe(0);
  });

  test('cancelling the response stream unsubscribes from the hub', async () => {
    const hub = new SseHub();
    const res = hub.stream();
    expect(hub.subscriberCount()).toBe(1);
    const reader = res.body!.getReader();
    await reader.read();
    await reader.cancel();
    await new Promise((r) => setTimeout(r, 10));
    expect(hub.subscriberCount()).toBe(0);
  });

  test('__unsubscribe closes the stream and is idempotent', async () => {
    const hub = new SseHub();
    const res = hub.stream();
    hub.broadcast({ data: 'one' });
    (res as any).__unsubscribe();
    (res as any).__unsubscribe();
    expect(hub.subscriberCount()).toBe(0);
    hub.broadcast({ data: 'two' });
    const body = await res.text();
    expect(body).toContain('data: one');
    expect(body).not.toContain('data: two');
  });

  test('custom headers are merged into the stream response', async () => {
    const hub = new SseHub();
    const res = hub.stream({ headers: { 'X-Stream': 'events' } });
    expect(res.headers.get('x-stream')).toBe('events');
    (res as any).__unsubscribe();
    await res.text();
  });

  test('a throwing subscriber is removed without breaking other subscribers', () => {
    const hub = new SseHub();
    const received: any[] = [];
    hub.subscribe(() => { throw new Error('bad subscriber'); });
    hub.subscribe((m) => received.push(m.data));
    hub.broadcast({ data: 'ok' });
    expect(received).toEqual(['ok']);
    expect(hub.subscriberCount()).toBe(1);
    const fn = () => {};
    hub.unsubscribe(fn);
  });
});
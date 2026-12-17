export interface SseMessage {
  event?: string;
  data: any;
  id?: string;
  retry?: number;
}

const ENCODER = new TextEncoder();

/** Normalize any async/sync iterable (or bare iterator) to an AsyncIterator. */
function toAsyncIterator(source: AsyncIterable<SseMessage> | Iterable<SseMessage> | AsyncIterator<SseMessage>): AsyncIterator<SseMessage> {
  const anySource = source as any;
  if (typeof anySource[Symbol.asyncIterator] === 'function') {
    return anySource[Symbol.asyncIterator]();
  }
  if (typeof anySource[Symbol.iterator] === 'function') {
    const it = anySource[Symbol.iterator]();
    return {
      next: async () => it.next(),
      return: it.return ? async () => it.return!() : undefined,
      throw: it.throw ? async (e?: any) => it.throw!(e) : undefined,
    } as AsyncIterator<SseMessage>;
  }
  return source as AsyncIterator<SseMessage>;
}

export function sseResponse(source: AsyncIterable<SseMessage> | Iterable<SseMessage>, options: { headers?: Record<string, string> } = {}): Response {
  const iterator = toAsyncIterator(source);
  let cancelled = false;

  const stream = new ReadableStream<Uint8Array>({
    async start(controller) {
      controller.enqueue(ENCODER.encode(': connected\n\n'));
      try {
        while (!cancelled) {
          const result = await iterator.next();
          if (result.done || cancelled) break;
          controller.enqueue(ENCODER.encode(formatMessage(result.value)));
        }
      } catch {
        // client disconnected or source errored — close cleanly
      } finally {
        try {
          await iterator.return?.();
        } catch {
          // ignore cleanup failures
        }
        try {
          controller.close();
        } catch {
          // stream already closed/cancelled
        }
      }
    },
    async cancel() {
      cancelled = true;
      try {
        await iterator.return?.();
      } catch {
        // ignore cleanup failures
      }
    },
  });

  return new Response(stream, {
    headers: {
      'Content-Type': 'text/event-stream',
      'Cache-Control': 'no-cache, no-transform',
      Connection: 'keep-alive',
      ...(options.headers ?? {}),
    },
  });
}

export function formatMessage(message: SseMessage): string {
  let out = '';
  if (message.event) out += `event: ${message.event}\n`;
  if (message.id) out += `id: ${message.id}\n`;
  if (message.retry !== undefined) out += `retry: ${message.retry}\n`;
  const data = typeof message.data === 'string' ? message.data : JSON.stringify(message.data);
  for (const line of data.split('\n')) {
    out += `data: ${line}\n`;
  }
  return out + '\n';
}

/** Broadcast helper: fan-out a single message to many subscribers. */
export class SseHub {
  private subscribers = new Set<(message: SseMessage) => void>();

  /** Subscribe; returns an unsubscribe function. */
  subscribe(listener: (message: SseMessage) => void): () => void {
    this.subscribers.add(listener);
    return () => this.subscribers.delete(listener);
  }

  broadcast(message: SseMessage): void {
    for (const sub of [...this.subscribers]) {
      try {
        sub(message);
      } catch {
        this.subscribers.delete(sub);
      }
    }
  }

  subscriberCount(): number {
    return this.subscribers.size;
  }

  /**
   * Create an infinite SSE Response bound to this hub (until client disconnects
   * or `response.__unsubscribe()` is called). Messages broadcast before the
   * client pulls or between pulls are queued, never dropped. The subscription
   * is removed when the stream is cancelled or closed.
   */
  stream(options: { headers?: Record<string, string> } = {}): Response {
    const queue: SseMessage[] = [];
    let pending: ((result: IteratorResult<SseMessage>) => void) | null = null;
    let closed = false;
    let unsubscribe: (() => void) | null = null;

    const close = () => {
      if (closed) return;
      closed = true;
      if (unsubscribe) {
        unsubscribe();
        unsubscribe = null;
      }
      queue.length = 0;
      if (pending) {
        const resolve = pending;
        pending = null;
        resolve({ value: undefined as any, done: true });
      }
    };

    const deliver = (message: SseMessage) => {
      if (closed) return;
      if (pending) {
        const resolve = pending;
        pending = null;
        resolve({ value: message, done: false });
      } else {
        queue.push(message);
      }
    };

    const source: AsyncIterable<SseMessage> = {
      [Symbol.asyncIterator]() {
        return {
          next(): Promise<IteratorResult<SseMessage>> {
            if (queue.length > 0) {
              return Promise.resolve({ value: queue.shift()!, done: false });
            }
            if (closed) {
              return Promise.resolve({ value: undefined as any, done: true });
            }
            return new Promise((resolve) => {
              pending = resolve;
            });
          },
          return(): Promise<IteratorResult<SseMessage>> {
            close();
            return Promise.resolve({ value: undefined as any, done: true });
          },
        };
      },
    };

    const response = sseResponse(source, options);
    unsubscribe = this.subscribe(deliver);
    (response as any).__unsubscribe = () => {
      close();
    };
    return response;
  }

  unsubscribe(fn: () => void): void {
    fn();
  }
}

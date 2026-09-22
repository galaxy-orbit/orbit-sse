export interface SseMessage {
  event?: string;
  data: any;
  id?: string;
  retry?: number;
}

const ENCODER = new TextEncoder();

export function sseResponse(source: AsyncIterable<SseMessage> | Iterable<SseMessage>, options: { headers?: Record<string, string> } = {}): Response {
  const stream = new ReadableStream({
    async start(controller) {
      controller.enqueue(ENCODER.encode(': connected\n\n'));
      try {
        for await (const message of source as AsyncIterable<SseMessage>) {
          controller.enqueue(ENCODER.encode(formatMessage(message)));
        }
      } catch {
        // client disconnected or source errored — close cleanly
      }
      controller.close();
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
    for (const sub of this.subscribers) {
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

  /** Create an infinite SSE Response bound to this hub (until client disconnects). */
  stream(options: { headers?: Record<string, string> } = {}): Response {
    let push: ((message: SseMessage) => void) | undefined;
    const source = {
      [Symbol.asyncIterator]: () => ({
        next: (): Promise<IteratorResult<SseMessage>> =>
          new Promise((resolve) => {
            push = (message) => resolve({ value: message, done: false });
          }),
      }),
    };
    const response = sseResponse(source as any, options);
    // wire hub -> stream; cleanup on cancel
    const unsubscribe = this.subscribe((message) => {
      try {
        push?.(message);
      } catch {
        this.unsubscribe(unsubscribe);
      }
    });
    (response as any).__unsubscribe = unsubscribe;
    return response;
  }

  unsubscribe(fn: () => void): void {
    fn();
  }
}

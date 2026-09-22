import 'reflect-metadata';
import { sseResponse, SseMessage } from './sse';

/**
 * Route decorator marking a handler as an SSE endpoint.
 * The handler returns an AsyncIterable of SseMessage (or plain objects);
 * Orbit serializes it as text/event-stream.
 */
export const SSE_METADATA = 'orbit:sse';

export function Sse(path: string): MethodDecorator {
  return (target: any, propertyKey: string | symbol) => {
    Reflect.defineMetadata(SSE_METADATA, { path }, target, propertyKey);
  };
}

export type { SseMessage } from './sse';

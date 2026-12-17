import 'reflect-metadata';
import { sseResponse, SseMessage } from './sse';

/**
 * Route decorator marking a handler as an SSE endpoint.
 * The handler returns an AsyncIterable of SseMessage (or plain objects);
 * Orbit serializes it as text/event-stream.
 */
export const SSE_METADATA = 'orbit:sse';
/** Core router metadata keys (kept as literals to avoid a runtime dependency on orbit-core). */
export const SSE_ROUTE_PATH_METADATA = 'orbit:route:path';
export const SSE_ROUTE_METHOD_METADATA = 'orbit:route:method';

export function Sse(path: string): MethodDecorator {
  return (target: any, propertyKey: string | symbol) => {
    Reflect.defineMetadata(SSE_METADATA, { path }, target, propertyKey);
    // Also register a GET route so the core route explorer discovers the handler.
    // The core pipeline streams AsyncIterable / ReadableStream results as text/event-stream.
    Reflect.defineMetadata(SSE_ROUTE_PATH_METADATA, path, target, propertyKey);
    Reflect.defineMetadata(SSE_ROUTE_METHOD_METADATA, 'GET', target, propertyKey);
  };
}

export type { SseMessage } from './sse';

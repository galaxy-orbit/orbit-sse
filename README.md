# @galaxy-stack/orbit-sse

[![npm version](https://img.shields.io/npm/v/@galaxy-stack/orbit-sse.svg)](https://www.npmjs.com/package/@galaxy-stack/orbit-sse)
[![docs](https://img.shields.io/badge/docs-galaxy--orbit--framework.vercel.app-blue)](https://galaxy-orbit-framework.vercel.app)

Part of the [Orbit framework](https://github.com/galaxy-orbit/packages) — a NestJS-style backend framework for [Bun](https://bun.sh).
**Server-Sent Events for Orbit** — `sseResponse` helper, `SseHub` broadcaster, `@Sse` decorator.

Part of the [Orbit framework](https://github.com/galaxy-orbit/packages) — a NestJS-style backend framework for [Bun](https://bun.sh).

## Installation

```bash
bun add @galaxy-stack/orbit-sse
```

## Usage

```ts
import { sseResponse, SseHub, type SseMessage } from '@galaxy-stack/orbit-sse';

// Stream an async iterable
async function* events(): AsyncGenerator<SseMessage> {
  yield { event: 'tick', data: { t: Date.now() } };
}

const response = sseResponse(events()); // text/event-stream Response

// Or broadcast via a hub
const hub = new SseHub();
const res = hub.stream();              // attach to a route
hub.broadcast({ event: 'msg', data: { hello: 'world' } });
```

## License

MIT

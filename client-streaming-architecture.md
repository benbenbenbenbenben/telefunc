# Multi-Transport Architecture for Telefunc Async Generators

## Current Architecture Analysis

### Existing Client Architecture
The current Telefunc client follows this flow:
1. [`remoteTelefunctionCall()`](packages/telefunc/client/remoteTelefunctionCall.ts:8) - Main entry point
2. [`serializeTelefunctionArguments()`](packages/telefunc/client/remoteTelefunctionCall/serializeTelefunctionArguments.ts:6) - Argument serialization
3. [`makeHttpRequest()`](packages/telefunc/client/remoteTelefunctionCall/makeHttpRequest.ts:13) - HTTP request via fetch
4. [`parseResponseBody()`](packages/telefunc/client/remoteTelefunctionCall/makeHttpRequest.ts:88) - Single JSON response parsing
5. Returns `Promise<unknown>` with `ret` property from response

### Key Extension Points
- **Transport Abstraction**: [`makeHttpRequest.ts`](packages/telefunc/client/remoteTelefunctionCall/makeHttpRequest.ts:13) needs transport abstraction layer
- **Request Routing**: [`remoteTelefunctionCall.ts`](packages/telefunc/client/remoteTelefunctionCall.ts:8) needs multi-transport routing
- **Server Integration**: Framework integrations need multiple endpoint support
- **Protocol Layer**: Shared JSON-lines protocol for streaming transports
- **Lifecycle**: Integration with existing [`onAbort`](packages/telefunc/client/remoteTelefunctionCall/onAbort.ts:19) mechanisms

## Multi-Transport Architecture Design

### 1. Build-Time Transport Detection & Code Generation

```typescript
// Generated at build time with transport selection
interface TelefunctionTransportMetadata {
  transport: 'http' | 'sse' | 'websocket';
  isStreaming: boolean;
  returnType: 'promise' | 'async-iterator';
}

// Build tool generates transport metadata map
const telefunctionMetadata: Record<string, TelefunctionTransportMetadata> = {
  'user/profile.telefunc.ts:getProfile': { transport: 'http', isStreaming: false, returnType: 'promise' },
  'user/profile.telefunc.ts:getUpdates': { transport: 'sse', isStreaming: true, returnType: 'async-iterator' },
  'user/chat.telefunc.ts:sendMessage': { transport: 'websocket', isStreaming: false, returnType: 'promise' }
};
```

### 2. Multi-Transport Request Routing Architecture

```mermaid
flowchart TD
    subgraph BuildTime["Build-Time Analysis"]
        SA[Static Analysis] --> TM[Transport Metadata]
        TM --> CG[Code Generation]
    end
    
    subgraph Client["Client Transport Layer"]
        RT[remoteTelefunctionCall] --> TD{Transport Detection}
        TD -->|Default| HTTP[HTTP POST Transport]
        TD -->|Streaming| SSE[SSE Transport]
        TD -->|Bidirectional| WS[WebSocket Transport]
    end
    
    subgraph Server["Server Transport Endpoints"]
        HE["/api/_telefunc<br/>HTTP POST"]
        SE["/api/_telefunc/sse<br/>Server-Sent Events"]
        WE["/api/_telefunc/ws<br/>WebSocket"]
        
        subgraph Core["Shared Core Engine"]
            RT_S[runTelefunc]
            JP[JSON-lines Protocol]
            EH[Error Handling]
        end
        
        HE --> RT_S
        SE --> RT_S
        WE --> RT_S
    end
    
    HTTP --> HE
    SSE --> SE
    WS --> WE
    
    BuildTime --> Client
```

### 3. Transport Implementations

#### **New Directory Structure**
```
packages/telefunc/client/transports/
├── TransportFactory.ts - Build-time transport selection
├── HttpTransport.ts - HTTP POST transport (refactored from existing)
├── SSETransport.ts - Server-Sent Events transport
└── WebSocketTransport.ts - WebSocket transport
```

#### **Transport Interface**
```typescript
interface Transport {
  makeRequest(context: CallContext): Promise<unknown> | AsyncIterable<unknown>
  supportsAbort: boolean
  isStreaming: boolean
  protocol: 'http' | 'sse' | 'websocket'
}
```

#### **A. HTTP Chunked Encoding Transport**
**Component**: `HttpTransport.ts` (refactored from existing `makeHttpRequest.ts`)

```typescript
class HttpTransport implements Transport {
  protocol = 'http' as const
  supportsAbort = true
  isStreaming = false

  async makeRequest(callContext: CallContext): Promise<unknown> {
    const response = await fetch(callContext.telefuncUrl, {
      method: 'POST',
      body: callContext.httpRequestBody,
      credentials: 'same-origin',
      headers: {
        ...callContext.httpHeaders,
        'Content-Type': 'text/plain',
        'Accept': 'application/x-ndjson' // Support for chunked streaming
      }
    });

    if (callContext.isStreaming) {
      return this.parseStreamingResponse(response, callContext);
    } else {
      return this.parseResponse(response, callContext);
    }
  }

  private async* parseStreamingResponse(response: Response, callContext: CallContext): AsyncIterable<unknown> {
    if (!response.body) throw new Error('No response body for streaming');
    yield* createJsonLinesIterator(response.body, callContext);
  }
}
```

#### **B. Server-Sent Events Transport**
**Component**: `SSETransport.ts`

```typescript
class SSETransport implements Transport {
  protocol = 'sse' as const
  supportsAbort = true
  isStreaming = true

  async makeRequest(callContext: CallContext): Promise<AsyncIterable<unknown>> {
    const sseUrl = callContext.telefuncUrl.replace(/\/_telefunc$/, '/_telefunc/sse');
    
    return new Promise((resolve, reject) => {
      const eventSource = new EventSource(sseUrl, {
        withCredentials: true
      });

      const asyncIterator = this.createSSEIterator(eventSource, callContext);
      
      eventSource.onopen = () => resolve(asyncIterator);
      eventSource.onerror = (error) => reject(new ConnectionError('SSE connection failed', error));
    });
  }

  private async* createSSEIterator(eventSource: EventSource, callContext: CallContext): AsyncIterable<unknown> {
    try {
      while (true) {
        const message = await this.waitForMessage(eventSource);
        
        if (message.type === 'chunk') {
          yield message.data;
        } else if (message.type === 'complete') {
          return;
        } else if (message.type === 'error') {
          throw createStreamingError(message, callContext);
        }
      }
    } finally {
      eventSource.close();
    }
  }
}
```

#### **C. WebSocket Transport**
**Component**: `WebSocketTransport.ts`

```typescript
class WebSocketTransport implements Transport {
  protocol = 'websocket' as const
  supportsAbort = true
  isStreaming = false

  async makeRequest(callContext: CallContext): Promise<unknown> {
    const wsUrl = callContext.telefuncUrl.replace(/^http/, 'ws').replace(/\/_telefunc$/, '/_telefunc/ws');
    
    return new Promise((resolve, reject) => {
      const websocket = new WebSocket(wsUrl);
      
      websocket.onopen = () => {
        websocket.send(JSON.stringify({
          type: 'telefunc-call',
          body: callContext.httpRequestBody,
          headers: callContext.httpHeaders
        }));
      };

      websocket.onmessage = (event) => {
        const response = JSON.parse(event.data);
        if (response.type === 'result') {
          resolve(response.data);
        } else if (response.type === 'error') {
          reject(createStreamingError(response, callContext));
        }
        websocket.close();
      };

      websocket.onerror = (error) => reject(new ConnectionError('WebSocket connection failed', error));
    });
  }
}
```

### 4. Shared JSON-Lines Protocol Infrastructure

**New Component**: `packages/telefunc/shared/protocols/JsonLinesProtocol.ts`

```typescript
async function* createJsonLinesIterator(
  stream: ReadableStream<Uint8Array>,
  callContext: CallContext
): AsyncIterable<unknown> {
  const reader = stream.getReader();
  const decoder = new TextDecoder();
  let buffer = '';

  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) break;

      buffer += decoder.decode(value, { stream: true });
      const lines = buffer.split('\n');
      buffer = lines.pop() || '';

      for (const line of lines) {
        if (line.trim()) {
          const parsed = parse(line);
          if (parsed.type === 'chunk') {
            yield parsed.data.value;
          } else if (parsed.type === 'complete') {
            return;
          } else if (parsed.type === 'error') {
            throw createStreamingError(parsed, callContext);
          }
        }
      }
    }
  } finally {
    reader.releaseLock();
  }
}
```

## Server-Side Transport Handler Architecture

### **New Directory Structure**
```
packages/telefunc/node/server/transports/
├── HttpTransportHandler.ts - HTTP POST handler (refactored from existing)
├── SSETransportHandler.ts - Server-Sent Events handler
└── WebSocketTransportHandler.ts - WebSocket handler
```

### **Transport Handler Interface**
```typescript
interface TransportHandler {
  handleRequest(request: TransportRequest): Promise<TransportResponse>
  protocol: 'http' | 'sse' | 'websocket'
  supportsStreaming: boolean
}
```

### **A. HTTP Transport Handler**
```typescript
class HttpTransportHandler implements TransportHandler {
  protocol = 'http' as const
  supportsStreaming = true

  async handleRequest(request: HttpTransportRequest): Promise<HttpTransportResponse> {
    const { url, method, body, context } = request;
    const httpResponse = await runTelefunc({ url, method, body, context });
    
    if (isStreamingResponse(httpResponse)) {
      return this.handleStreamingResponse(httpResponse);
    } else {
      return this.handleStandardResponse(httpResponse);
    }
  }

  private async handleStreamingResponse(httpResponse: StreamingHttpResponse): Promise<HttpTransportResponse> {
    const stream = new ReadableStream({
      async start(controller) {
        try {
          for await (const chunk of httpResponse.asyncIterable) {
            const jsonLine = stringify({ type: 'chunk', data: { value: chunk } }) + '\n';
            controller.enqueue(new TextEncoder().encode(jsonLine));
          }
          const completeLine = stringify({ type: 'complete' }) + '\n';
          controller.enqueue(new TextEncoder().encode(completeLine));
        } catch (error) {
          const errorLine = stringify({ type: 'error', data: { message: error.message } }) + '\n';
          controller.enqueue(new TextEncoder().encode(errorLine));
        } finally {
          controller.close();
        }
      }
    });

    return {
      statusCode: 200,
      headers: { 'Content-Type': 'application/x-ndjson' },
      body: stream
    };
  }
}
```

### **B. SSE Transport Handler**
```typescript
class SSETransportHandler implements TransportHandler {
  protocol = 'sse' as const
  supportsStreaming = true

  async handleRequest(request: SSETransportRequest): Promise<SSETransportResponse> {
    const { url, method, body, context } = request;
    const httpResponse = await runTelefunc({ url, method, body, context });

    const stream = new ReadableStream({
      async start(controller) {
        const encoder = new TextEncoder();
        
        try {
          // Send initial connection confirmation
          controller.enqueue(encoder.encode('event: connected\ndata: {}\n\n'));
          
          for await (const chunk of httpResponse.asyncIterable) {
            const sseData = `event: chunk\ndata: ${stringify({ value: chunk })}\n\n`;
            controller.enqueue(encoder.encode(sseData));
          }
          
          // Send completion event
          controller.enqueue(encoder.encode('event: complete\ndata: {}\n\n'));
        } catch (error) {
          const errorData = `event: error\ndata: ${stringify({ message: error.message })}\n\n`;
          controller.enqueue(encoder.encode(errorData));
        } finally {
          controller.close();
        }
      }
    });

    return {
      statusCode: 200,
      headers: {
        'Content-Type': 'text/event-stream',
        'Cache-Control': 'no-cache',
        'Connection': 'keep-alive'
      },
      body: stream
    };
  }
}
```

### **C. WebSocket Transport Handler**
```typescript
class WebSocketTransportHandler implements TransportHandler {
  protocol = 'websocket' as const
  supportsStreaming = false

  async handleRequest(request: WebSocketTransportRequest): Promise<void> {
    const { websocket, upgradeRequest } = request;
    
    websocket.onmessage = async (event) => {
      try {
        const message = JSON.parse(event.data);
        
        if (message.type === 'telefunc-call') {
          const { url, method, body, context } = this.parseMessage(message, upgradeRequest);
          const httpResponse = await runTelefunc({ url, method, body, context });
          
          websocket.send(JSON.stringify({
            type: 'result',
            data: httpResponse.body
          }));
        }
      } catch (error) {
        websocket.send(JSON.stringify({
          type: 'error',
          data: { message: error.message }
        }));
      }
    };

    websocket.onerror = (error) => {
      console.error('WebSocket error:', error);
      websocket.close();
    };
  }
}
```

## Framework Integration Points

### **1. Express Middleware Extensions**
```typescript
// NEW: packages/telefunc/node/express/index.ts
export function createTelefuncHandler(options: TelefuncOptions = {}) {
  return {
    // Existing HTTP POST handler
    http: (req: express.Request, res: express.Response, next: express.NextFunction) => {
      const handler = new HttpTransportHandler();
      return handler.handleRequest({ url: req.url, method: req.method, body: req.body, context: req.context });
    },

    // New SSE handler
    sse: (req: express.Request, res: express.Response, next: express.NextFunction) => {
      const handler = new SSETransportHandler();
      return handler.handleRequest({ url: req.url, method: req.method, body: req.body, context: req.context });
    },

    // New WebSocket handler
    websocket: (server: http.Server) => {
      const wss = new WebSocketServer({ server });
      const handler = new WebSocketTransportHandler();
      
      wss.on('connection', (websocket, request) => {
        handler.handleRequest({ websocket, upgradeRequest: request });
      });
    }
  };
}
```

### **2. Next.js API Route Extensions**
```typescript
// NEW: examples/next/pages/api/_telefunc/sse.ts
import { telefuncSSE } from 'telefunc/next'
export default telefuncSSE

// NEW: examples/next/pages/api/_telefunc/ws.ts
import { telefuncWebSocket } from 'telefunc/next'
export default telefuncWebSocket

// NEW: packages/telefunc/node/next/handlers.ts
export function telefuncSSE(req: NextApiRequest, res: NextApiResponse) {
  const handler = new SSETransportHandler();
  return handler.handleRequest({ url: req.url, method: req.method, body: req.body, context: getContext(req) });
}

export function telefuncWebSocket(req: NextApiRequest, res: NextApiResponse) {
  if (req.method === 'GET') {
    // WebSocket upgrade handling
    const handler = new WebSocketTransportHandler();
    // Implementation depends on Next.js WebSocket support
  }
}
```

### **3. Vite Dev Server Extensions**
```typescript
// NEW: packages/telefunc/node/vite/plugins/sseConfig.ts
export function sseConfig(): Plugin {
  return {
    name: 'telefunc:sse',
    configureServer(server) {
      server.middlewares.use('/_telefunc/sse', async (req, res, next) => {
        const handler = new SSETransportHandler();
        const response = await handler.handleRequest({
          url: req.url,
          method: req.method,
          body: await getBody(req),
          context: getContext(req)
        });
        
        res.writeHead(response.statusCode, response.headers);
        if (response.body instanceof ReadableStream) {
          const reader = response.body.getReader();
          try {
            while (true) {
              const { done, value } = await reader.read();
              if (done) break;
              res.write(value);
            }
          } finally {
            reader.releaseLock();
            res.end();
          }
        }
      });
    }
  };
}

// NEW: packages/telefunc/node/vite/plugins/webSocketConfig.ts
export function webSocketConfig(): Plugin {
  return {
    name: 'telefunc:websocket',
    configureServer(server) {
      const wss = new WebSocketServer({ server: server.httpServer });
      const handler = new WebSocketTransportHandler();
      
      wss.on('connection', (websocket, request) => {
        if (request.url?.startsWith('/_telefunc/ws')) {
          handler.handleRequest({ websocket, upgradeRequest: request });
        }
      });
    }
  };
}
```

### **4. Nuxt Server Integration**
```typescript
// NEW: packages/telefunc/node/nuxt/runtime/sse.ts
export default defineEventHandler(async (event) => {
  const handler = new SSETransportHandler();
  return handler.handleRequest({
    url: event.node.req.url,
    method: event.node.req.method,
    body: await readBody(event),
    context: getContext(event)
  });
});

// NEW: packages/telefunc/node/nuxt/runtime/websocket.ts
export default defineWebSocketHandler({
  async message(peer, message) {
    const handler = new WebSocketTransportHandler();
    // Handle WebSocket message through telefunc
  }
});
```

## Transport Performance & Selection Criteria

### **Transport Comparison Table**

| Feature | HTTP POST | HTTP Chunked | Server-Sent Events | WebSocket |
|---------|-----------|--------------|-------------------|-----------|
| **Direction** | Request/Response | Server → Client | Server → Client | Bidirectional |
| **Use Case** | Standard telefunctions | Async generators | Async generators | Real-time bidirectional |
| **Connection** | One per request | One per request | Persistent | Persistent |
| **Overhead** | High | Medium | Medium | Low |
| **Browser Support** | Universal | Universal | Modern browsers | Modern browsers |
| **Firewall/Proxy** | Excellent | Excellent | Good | Fair |
| **Complexity** | Low | Low | Medium | High |
| **Auto-retry** | Built-in fetch | Built-in fetch | Manual implementation | Manual implementation |
| **Stream Resume** | No | No | No | Possible |

### **Selection Logic**
```typescript
function selectTransport(telefunction: TelefunctionMetadata): TransportType {
  // Build-time static analysis determines transport
  if (telefunction.isAsyncGenerator) {
    return 'sse'; // Unidirectional streaming
  } else if (telefunction.requiresBidirectional) {
    return 'websocket'; // Real-time bidirectional
  } else {
    return 'http'; // Standard request/response
  }
}
```

### 5. Enhanced Error Handling & Connection Lifecycle

**Transport-Specific Error Types**:
```typescript
interface TransportError extends TelefunctionError {
  transport: 'http' | 'sse' | 'websocket';
  isConnectionError?: boolean;
  retryAttempt?: number;
  isStreamingError?: boolean;
}

interface SSEConnectionError extends TransportError {
  transport: 'sse';
  eventSourceState: number;
  lastEventId?: string;
}

interface WebSocketConnectionError extends TransportError {
  transport: 'websocket';
  websocketState: number;
  closeCode?: number;
  closeReason?: string;
}
```

**Automatic Retry Logic for Streaming Transports**:
```typescript
async function* withRetry<T>(
  streamFactory: () => AsyncIterable<T>,
  transport: TransportType,
  maxRetries: number = 3
): AsyncIterable<T> {
  let retryCount = 0;
  
  while (retryCount <= maxRetries) {
    try {
      yield* streamFactory();
      return;
    } catch (error) {
      if (isRetryableError(error, transport) && retryCount < maxRetries) {
        retryCount++;
        await delay(exponentialBackoff(retryCount));
        continue;
      }
      throw error;
    }
  }
}

function isRetryableError(error: Error, transport: TransportType): boolean {
  // Transport-specific retry logic
  switch (transport) {
    case 'sse':
      return error.name === 'NetworkError' || error.name === 'EventSourceError';
    case 'websocket':
      return error.name === 'NetworkError' || (error as any).code >= 1006;
    default:
      return false;
  }
}
```

## URL Routing Strategy

### **Transport-Specific Endpoints**
```
/api/_telefunc          → HTTP POST (existing, unchanged)
/api/_telefunc/sse      → Server-Sent Events endpoint
/api/_telefunc/ws       → WebSocket upgrade endpoint
```

### **Routing Implementation**
```typescript
// Client-side URL generation
function getTelefuncUrl(transport: TransportType, baseUrl: string): string {
  switch (transport) {
    case 'http':
      return baseUrl; // /api/_telefunc
    case 'sse':
      return baseUrl + '/sse'; // /api/_telefunc/sse
    case 'websocket':
      return baseUrl.replace(/^http/, 'ws') + '/ws'; // ws://localhost:3000/api/_telefunc/ws
    default:
      return baseUrl;
  }
}
```

## Configuration System

### **Server Configuration**
```typescript
// Enhanced telefunc config
interface TelefuncConfig {
  transports: {
    http: {
      enabled: true; // Always enabled for backward compatibility
      endpoint?: string;
    };
    sse: {
      enabled: boolean;
      endpoint?: string;
      maxConnections?: number;
      heartbeatInterval?: number;
    };
    websocket: {
      enabled: boolean;
      endpoint?: string;
      maxConnections?: number;
      pingInterval?: number;
    };
  };
  fallback: {
    enableAutoFallback: boolean;
    fallbackOrder: TransportType[];
  };
}

// Default configuration
const defaultConfig: TelefuncConfig = {
  transports: {
    http: { enabled: true },
    sse: { enabled: true, endpoint: '/_telefunc/sse' },
    websocket: { enabled: true, endpoint: '/_telefunc/ws' }
  },
  fallback: {
    enableAutoFallback: true,
    fallbackOrder: ['websocket', 'sse', 'http']
  }
};
```

### **Build-Time Configuration**
```typescript
// Vite/Webpack plugin options
telefunc({
  transports: {
    detectAsyncGenerators: true, // Auto-detect SSE candidates
    enableWebSocket: true, // Enable WebSocket transport
    staticAnalysis: true, // Build-time transport selection
    fallbackStrategy: 'graceful' // 'graceful' | 'fail-fast' | 'disabled'
  },
  development: {
    enableAllTransports: true, // Enable all transports in dev mode
    transportLogging: true // Log transport selection decisions
  }
})
```

### 6. Enhanced Abort Integration

**Multi-Transport Abort Controller Support**:
```typescript
interface MultiTransportCallContext extends CallContext {
  abortController?: AbortController;
  transport: TransportType;
  onTransportAbort?: (reason: string, transport: TransportType) => void;
}

// Transport-specific abort handling
class TransportAbortController {
  private abortController: AbortController;
  private transport: TransportType;

  constructor(transport: TransportType) {
    this.abortController = new AbortController();
    this.transport = transport;
  }

  abort(reason?: string) {
    switch (this.transport) {
      case 'sse':
        // Close EventSource connection
        this.closeSSEConnection(reason);
        break;
      case 'websocket':
        // Close WebSocket connection
        this.closeWebSocketConnection(reason);
        break;
      case 'http':
        // Abort fetch request
        this.abortController.abort(reason);
        break;
    }
  }

  get signal() {
    return this.abortController.signal;
  }
}

// Integration with existing onAbort system
function createAbortableTransport(transport: Transport, abortController: TransportAbortController) {
  return {
    async makeRequest(context: CallContext) {
      if (abortController.signal.aborted) {
        throw new Error(`Transport ${transport.protocol} aborted before request`);
      }

      const result = await transport.makeRequest({
        ...context,
        abortSignal: abortController.signal
      });

      if (transport.isStreaming && Symbol.asyncIterator in result) {
        return createAbortableAsyncIterator(result as AsyncIterable<unknown>, abortController);
      }

      return result;
    }
  };
}
```

## Developer-Facing API Design

### 1. Multi-Transport Telefunction Calls

```typescript
// Current API (unchanged) - automatically selects optimal transport
const result = await someFunction(args); // Promise<ReturnType>

// Streaming API - uses SSE transport for async generators
for await (const chunk of streamingFunction(args)) {
  console.log(chunk); // Each yielded value from async generator
}

// Real-time bidirectional - uses WebSocket transport
const chatResult = await realtimeChatFunction(message); // WebSocket call

// Manual transport selection (advanced usage)
config.transport = 'websocket';
const result = await someFunction(args); // Forces WebSocket transport
```

### 2. Transport-Aware Error Handling

```typescript
try {
  for await (const chunk of streamingFunction(args)) {
    console.log(chunk);
  }
} catch (error) {
  if (error.transport === 'sse') {
    console.log('SSE connection error:', error.eventSourceState);
    // Potentially retry with HTTP chunked encoding
  } else if (error.transport === 'websocket') {
    console.log('WebSocket error:', error.closeCode, error.closeReason);
    // Potentially retry with SSE
  } else if (error.isConnectionError) {
    console.log('Network connection failed, trying fallback transport');
  }
}
```

### 3. Advanced Configuration & Monitoring

```typescript
// Transport selection override
config.transports.preferredOrder = ['websocket', 'sse', 'http'];
config.transports.maxRetries = 3;

// Transport event monitoring
config.onTransportSelection = (telefunction: string, transport: TransportType) => {
  console.log(`Using ${transport} transport for ${telefunction}`);
};

config.onTransportFallback = (from: TransportType, to: TransportType, reason: string) => {
  console.log(`Falling back from ${from} to ${to}: ${reason}`);
};

config.onTransportError = (transport: TransportType, error: TransportError) => {
  console.log(`Transport ${transport} error:`, error);
};
```

## Integration Points Summary

### **Files Requiring Modification:**

1. **[`remoteTelefunctionCall.ts`](packages/telefunc/client/remoteTelefunctionCall.ts:8)**
   - Add multi-transport detection logic
   - Route to appropriate transport handler
   - Handle transport fallback logic

2. **[`makeHttpRequest.ts`](packages/telefunc/client/remoteTelefunctionCall/makeHttpRequest.ts:13)**
   - Refactor into HttpTransport class
   - Extract common request logic
   - Add chunked encoding support for streaming

3. **Server framework integrations**
   - Add SSE and WebSocket endpoint handlers
   - Extend existing HTTP handlers
   - Maintain backward compatibility

### **New Files Required:**

#### **Client-Side**
1. **`packages/telefunc/client/transports/TransportFactory.ts`** - Transport selection and instantiation
2. **`packages/telefunc/client/transports/SSETransport.ts`** - Server-Sent Events client implementation
3. **`packages/telefunc/client/transports/WebSocketTransport.ts`** - WebSocket client implementation
4. **`packages/telefunc/client/transports/TransportAbortController.ts`** - Multi-transport abort handling

#### **Server-Side**
1. **`packages/telefunc/node/server/transports/SSETransportHandler.ts`** - SSE server implementation
2. **`packages/telefunc/node/server/transports/WebSocketTransportHandler.ts`** - WebSocket server implementation
3. **`packages/telefunc/shared/protocols/JsonLinesProtocol.ts`** - Shared streaming protocol

#### **Framework Extensions**
1. **`packages/telefunc/node/express/multiTransport.ts`** - Express middleware for all transports
2. **`packages/telefunc/node/next/sseHandler.ts`** - Next.js SSE API route handler
3. **`packages/telefunc/node/next/websocketHandler.ts`** - Next.js WebSocket handler
4. **`packages/telefunc/node/vite/plugins/sseConfig.ts`** - Vite dev server SSE support
5. **`packages/telefunc/node/vite/plugins/webSocketConfig.ts`** - Vite dev server WebSocket support

### **Build-Time Integration:**

1. **Static Analysis Plugin** - Detect async generators and transport requirements
2. **Metadata Generation** - Create transport selection metadata
3. **Type Generation** - Generate transport-aware TypeScript types
4. **Framework Integration** - Auto-configure transport endpoints

## Implementation Strategy

### **Phase 1: Foundation & HTTP Chunked Encoding**
- Refactor existing HTTP transport into pluggable architecture
- Implement JSON-lines protocol for HTTP chunked encoding
- Add basic transport abstraction layer
- Maintain 100% backward compatibility

### **Phase 2: Server-Sent Events Transport**
- Implement SSE client and server handlers
- Add SSE endpoints to framework integrations
- Implement connection management and error handling
- Add fallback from SSE to HTTP chunked encoding

### **Phase 3: WebSocket Transport**
- Implement WebSocket client and server handlers
- Add WebSocket endpoints to framework integrations
- Implement bidirectional communication patterns
- Add comprehensive transport selection logic

### **Phase 4: Integration & Optimization**
- Build-time transport detection and optimization
- Advanced error handling and retry logic
- Performance optimization and monitoring
- Developer experience improvements and documentation

This architecture provides a comprehensive multi-transport system that maintains telefunc's core philosophy of simplicity while extending capabilities for modern real-time and streaming use cases through SSE and WebSocket alternatives.
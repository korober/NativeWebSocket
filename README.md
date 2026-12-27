# NativeWebSocket for Unity · Korober

Unity package based on [endel/NativeWebSocket upm-2](https://github.com/endel/NativeWebSocket/tree/ab561fd372e3a2016b790b9e37277c84e1d3345b). The `korober` branch contains the installable source. No publishing step is required.

## Installation

In Unity Package Manager, select **Install package from git URL** and enter
`https://github.com/korober/NativeWebSocket.git#korober`.
Commit the resulting project lock file. For a fixed release use `#2.0.8-korober.1`.

## Connection lifetime

- Create one socket per connection. Use `OnOpen` for readiness. On native platforms the task returned by `Connect()` tracks the receive loop. WebGL starts the browser connection and returns immediately.
- The default constructor captures the current synchronization context. Native clients can pass a serial context with `new WebSocket(context, url)`. With a null context call `DispatchMessageQueue()` regularly.
- Subscribe to `OnMessageWithKind` for bytes and `MessageKind.Text` or `MessageKind.Binary`. The original `OnMessage` remains available. Handler exceptions are reported via `OnError`.
- Native sends share one writer. Each task tracks its own local write. Keep binary data unchanged until its task completes. Browser sends complete on handoff to JavaScript. Only an application response can confirm processing by the peer.
- Use `Close()` for an orderly shutdown and `Abort()` to interrupt native I/O. Browser cancellation requests a close. Always call `Dispose()` when releasing the socket, including after a failed connection. Disposal detaches browser callbacks and releases the handle.

## Regression tests

Run `dotnet run --project Tests~/Tests.csproj -c Release` with .NET 10 and `node Tests~/WebGL.cjs` with Node.js. The JavaScript test exercises the bridge with a simulated browser socket.

## Credits

Original work by Endel Dreyer and Jiri Hybek. See [LICENSE](LICENSE). Korober modifications cover send serialization, message dispatch, cancellation and resource ownership. The original license header on the JavaScript compatibility shim is preserved.

#if !UNITY_WEBGL || UNITY_EDITOR

using System;
using System.Collections.Generic;
using System.IO;
using System.Net.WebSockets;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

namespace NativeWebSocket
{
    // Modified by Korober. One writer owns both message types for the lifetime of a connection.
    internal sealed class SocketWriter
    {
        private readonly System.Net.WebSockets.WebSocket socket;
        private readonly CancellationToken token;
        private readonly Queue<Write> pending = new Queue<Write>();
        private bool writing;
        private bool closing;
        private Exception failure;
        private TaskCompletionSource<bool> drained;

        private readonly struct Write
        {
            public readonly ArraySegment<byte> Data;
            public readonly WebSocketMessageType Type;
            public readonly TaskCompletionSource<bool> Completion;

            public Write(ArraySegment<byte> data, WebSocketMessageType type)
            {
                Data = data;
                Type = type;
                Completion = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            }
        }

        public SocketWriter(System.Net.WebSockets.WebSocket socket, CancellationToken token)
        {
            this.socket = socket;
            this.token = token;
        }

        public Task Send(byte[] data, WebSocketMessageType type)
        {
            var segment = new ArraySegment<byte>(data);
            lock (pending)
            {
                if (closing || socket.State != System.Net.WebSockets.WebSocketState.Open)
                    throw new WebSocketInvalidStateException("WebSocket is not open for writing.");

                if (writing)
                {
                    var next = new Write(segment, type);
                    pending.Enqueue(next);
                    return next.Completion.Task;
                }
                writing = true;
            }

            // The common case returns the underlying task without allocating a completion source.
            Task first;
            try { first = socket.SendAsync(segment, type, true, token); }
            catch (Exception error)
            {
                Fail(error);
                throw;
            }
            _ = DrainAsync(first);
            return first;
        }

        private async Task DrainAsync(Task first)
        {
            Write current = default;
            try
            {
                await first.ConfigureAwait(false);
                while (true)
                {
                    lock (pending)
                    {
                        // Dequeue or relinquish ownership atomically, including after an async write.
                        if (pending.Count == 0)
                        {
                            writing = false;
                            drained?.TrySetResult(true);
                            return;
                        }
                        current = pending.Dequeue();
                    }

                    await socket.SendAsync(current.Data, current.Type, true, token).ConfigureAwait(false);
                    current.Completion.TrySetResult(true);
                }
            }
            catch (Exception error)
            {
                current.Completion?.TrySetException(error);
                Fail(error);
            }
        }

        public Task FinishAsync()
        {
            lock (pending)
            {
                closing = true;
                if (failure != null) return Task.FromException(failure);
                if (!writing) return Task.CompletedTask;
                if (drained == null) drained = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
                return drained.Task;
            }
        }

        public void Stop(Exception error)
        {
            lock (pending)
            {
                closing = true;
                if (failure != null) return;
                failure = error;
                while (pending.Count > 0) pending.Dequeue().Completion.TrySetException(error);
                drained?.TrySetException(error);
            }
        }

        private void Fail(Exception error)
        {
            Stop(error);
            try { socket.Abort(); }
            catch (ObjectDisposedException) { }
        }
    }

    public class WebSocket : IWebSocket, IDisposable
    {
        private static readonly SendOrPostCallback DispatchQueuedMessagesCallback = DispatchQueuedMessagesOnSyncContext;

        public event WebSocketOpenEventHandler OnOpen;
        public event WebSocketMessageEventHandler OnMessage;
        public event WebSocketTypedMessageEventHandler OnMessageWithKind;
        public event WebSocketErrorEventHandler OnError;
        public event WebSocketCloseEventHandler OnClose;

        private Uri uri;
        private Dictionary<string, string> headers;
        private List<string> subprotocols;
        private ClientWebSocket m_Socket;

        private CancellationTokenSource m_TokenSource;
        private CancellationToken m_CancellationToken;

        private readonly SynchronizationContext _syncContext;
        // Use the same queue for lifecycle events and data, including with a custom context.
        private readonly struct Incoming
        {
            public readonly Action Callback;
            public readonly byte[] Data;
            public readonly MessageKind Kind;

            public Incoming(Action callback, byte[] data, MessageKind kind)
            {
                Callback = callback;
                Data = data;
                Kind = kind;
            }
        }

        private List<Incoming> incoming = new List<Incoming>();
        private List<Incoming> dispatch = new List<Incoming>();
        private readonly object incomingLock = new object();
        private bool scheduled;
        private bool dispatching;

        private SocketWriter writer;
        private readonly object lifecycle = new object();
        private bool connecting;
        private volatile bool disposed;

        public WebSocket(SynchronizationContext context, string url, Dictionary<string, string> headers = null) : this(url, headers)
        {
            _syncContext = context;
        }

        public WebSocket(string url, Dictionary<string, string> headers = null)
        {
            uri = new Uri(url);
            _syncContext = SynchronizationContext.Current;
            this.headers = headers;
            subprotocols = null;

            string protocol = uri.Scheme;
            if (!protocol.Equals("ws") && !protocol.Equals("wss"))
                throw new ArgumentException("Unsupported protocol: " + protocol);
        }

        public WebSocket(string url, string subprotocol, Dictionary<string, string> headers = null)
        {
            uri = new Uri(url);
            _syncContext = SynchronizationContext.Current;
            this.headers = headers;
            subprotocols = new List<string>(1) { subprotocol };

            string protocol = uri.Scheme;
            if (!protocol.Equals("ws") && !protocol.Equals("wss"))
                throw new ArgumentException("Unsupported protocol: " + protocol);
        }

        public WebSocket(string url, List<string> subprotocols, Dictionary<string, string> headers = null)
        {
            uri = new Uri(url);
            _syncContext = SynchronizationContext.Current;
            this.headers = headers;
            this.subprotocols = subprotocols;

            string protocol = uri.Scheme;
            if (!protocol.Equals("ws") && !protocol.Equals("wss"))
                throw new ArgumentException("Unsupported protocol: " + protocol);
        }

        private void EnqueueEvent(Action callback) => Enqueue(new Incoming(callback, null, default));

        private void EnqueueMessage(byte[] data, WebSocketMessageType type) =>
            Enqueue(new Incoming(null, data, type == WebSocketMessageType.Text ? MessageKind.Text : MessageKind.Binary));

        private void Enqueue(Incoming item)
        {
            lock (incomingLock)
            {
                incoming.Add(item);
                if (_syncContext == null || scheduled) return;
                scheduled = true;
            }
            _syncContext.Post(DispatchQueuedMessagesCallback, this);
        }

        private static void DispatchQueuedMessagesOnSyncContext(object socket) => ((WebSocket)socket).DrainIncoming();

        /// <summary>Call once per update when no synchronization context is provided.</summary>
        public void DispatchMessageQueue()
        {
            if (_syncContext == null) DrainIncoming();
        }

        private void DrainIncoming()
        {
            lock (incomingLock)
            {
                if (dispatching) return;
                dispatching = true;
                var tmp = dispatch;
                dispatch = incoming;
                incoming = tmp;
            }
            try
            {
                foreach (var item in dispatch)
                {
                    if (disposed) break;
                    try
                    {
                        if (item.Callback != null) item.Callback();
                        else
                        {
                            OnMessageWithKind?.Invoke(item.Data, item.Kind);
                            OnMessage?.Invoke(item.Data);
                        }
                    }
                    catch (Exception error)
                    {
                        try { OnError?.Invoke("WebSocket callback failed: " + error.GetType().Name); }
                        catch (Exception handlerError) { System.Diagnostics.Trace.TraceError(handlerError.ToString()); }
                    }
                }
            }
            finally
            {
                dispatch.Clear();
                bool again;
                lock (incomingLock)
                {
                    dispatching = false;
                    scheduled = again = !disposed && _syncContext != null && incoming.Count > 0;
                }
                if (again) _syncContext.Post(DispatchQueuedMessagesCallback, this);
            }
        }

        public void CancelConnection() => Abort();

        public void Abort()
        {
            ClientWebSocket socket;
            SocketWriter output;
            CancellationTokenSource cancellation;
            lock (lifecycle)
            {
                if (!connecting) return;
                socket = m_Socket;
                output = writer;
                cancellation = m_TokenSource;
            }
            output.Stop(new OperationCanceledException("WebSocket aborted."));
            try { socket.Abort(); }
            catch (ObjectDisposedException) { }
            try { cancellation.Cancel(); }
            catch (ObjectDisposedException) { }
        }

        public void Dispose()
        {
            lock (lifecycle)
            {
                if (disposed) return;
                disposed = true;
            }
            Abort();
        }

        public async Task Connect()
        {
            lock (lifecycle)
            {
                if (disposed) throw new ObjectDisposedException(nameof(WebSocket));
                if (connecting) throw new WebSocketInvalidStateException("A connection is already active.");
                m_Socket = new ClientWebSocket();
                m_TokenSource = new CancellationTokenSource();
                m_CancellationToken = m_TokenSource.Token;
                writer = new SocketWriter(m_Socket, m_CancellationToken);
                connecting = true;
            }

            try
            {
                if (headers != null)
                {
                    foreach (var header in headers)
                    {
                        m_Socket.Options.SetRequestHeader(header.Key, header.Value);
                    }
                }

                if (subprotocols != null)
                {
                    foreach (string subprotocol in subprotocols)
                    {
                        m_Socket.Options.AddSubProtocol(subprotocol);
                    }
                }

                await m_Socket.ConnectAsync(uri, m_CancellationToken).ConfigureAwait(false);

                EnqueueEvent(() => OnOpen?.Invoke());

                await Receive().ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                EnqueueEvent(() => OnError?.Invoke(ex.Message));
                EnqueueEvent(() => OnClose?.Invoke(WebSocketCloseCode.Abnormal));
            }
            finally
            {
                writer.Stop(new OperationCanceledException("WebSocket closed."));
                m_TokenSource.Cancel();
                m_Socket.Dispose();
                m_TokenSource.Dispose();
                lock (lifecycle) connecting = false;
            }
        }

        public WebSocketState State
        {
            get
            {
                if (m_Socket == null)
                {
                    return WebSocketState.Closed;
                }

                switch (m_Socket.State)
                {
                    case System.Net.WebSockets.WebSocketState.Connecting:
                        return WebSocketState.Connecting;

                    case System.Net.WebSockets.WebSocketState.Open:
                        return WebSocketState.Open;

                    case System.Net.WebSockets.WebSocketState.CloseSent:
                    case System.Net.WebSockets.WebSocketState.CloseReceived:
                        return WebSocketState.Closing;

                    case System.Net.WebSockets.WebSocketState.Closed:
                        return WebSocketState.Closed;

                    default:
                        return WebSocketState.Closed;
                }
            }
        }

        public Task Send(byte[] bytes) => GetWriter().Send(bytes, WebSocketMessageType.Binary);

        public Task SendText(string message) => GetWriter().Send(Encoding.UTF8.GetBytes(message), WebSocketMessageType.Text);

        private SocketWriter GetWriter() => writer ?? throw new WebSocketInvalidStateException("WebSocket has not connected.");

        public async Task Receive()
        {
            WebSocketCloseCode closeCode = WebSocketCloseCode.Abnormal;
            ArraySegment<byte> buffer = new ArraySegment<byte>(new byte[65536]);
            try
            {
                while (m_Socket.State == System.Net.WebSockets.WebSocketState.Open)
                {
                    var result = await m_Socket.ReceiveAsync(buffer, m_CancellationToken).ConfigureAwait(false);

                    if (result.MessageType == WebSocketMessageType.Close)
                    {
                        closeCode = WebSocketHelpers.ParseCloseCodeEnum((int)(result.CloseStatus ?? WebSocketCloseStatus.Empty));
                        await EchoCloseFrame(closeCode).ConfigureAwait(false);
                        break;
                    }

                    if (result.EndOfMessage)
                    {
                        // Fast path: single-frame message, avoid MemoryStream
                        var data = new byte[result.Count];
                        Buffer.BlockCopy(buffer.Array, buffer.Offset, data, 0, result.Count);
                        EnqueueMessage(data, result.MessageType);
                    }
                    else
                    {
                        // Multi-frame message: accumulate in MemoryStream
                        using (var ms = new MemoryStream())
                        {
                            ms.Write(buffer.Array, buffer.Offset, result.Count);

                            do
                            {
                                result = await m_Socket.ReceiveAsync(buffer, m_CancellationToken).ConfigureAwait(false);
                                if (result.MessageType == WebSocketMessageType.Close)
                                {
                                    closeCode = WebSocketHelpers.ParseCloseCodeEnum((int)(result.CloseStatus ?? WebSocketCloseStatus.Empty));
                                    await EchoCloseFrame(closeCode).ConfigureAwait(false);
                                    return;
                                }
                                ms.Write(buffer.Array, buffer.Offset, result.Count);
                            }
                            while (!result.EndOfMessage);

                            var data = ms.ToArray();
                            EnqueueMessage(data, result.MessageType);
                        }
                    }
                }
            }
            catch (Exception)
            {
                m_TokenSource.Cancel();
            }
            finally
            {
                EnqueueEvent(() => OnClose?.Invoke(closeCode));
            }
        }

        public async Task Close(WebSocketCloseCode code = WebSocketCloseCode.Normal, string reason = null)
        {
            if (State != WebSocketState.Open)
                return;

            var socket = m_Socket;
            var token = m_CancellationToken;
            await writer.FinishAsync().ConfigureAwait(false);
            if (socket.State == System.Net.WebSockets.WebSocketState.Open)
                await socket.CloseAsync((WebSocketCloseStatus)(int)code, reason ?? string.Empty, token).ConfigureAwait(false);
        }

        /// <summary>
        /// Completes the closing handshake, echoing back the code the peer sent.
        /// </summary>
        /// <remarks>
        /// Servers read their own close code from this response: replying with a
        /// different code (or not replying at all, which leaves them with 1006)
        /// makes a deliberate close look like a dropped connection. `Close()` can't
        /// be used here -- the socket is in `CloseReceived` at this point, and it
        /// would answer with `Normal` (1000) rather than the received code.
        /// </remarks>
        private async Task EchoCloseFrame(WebSocketCloseCode code)
        {
            // 1005/1006 mean "no code was received" -- they can't go back on the wire
            var status = (code == WebSocketCloseCode.NoStatus || code == WebSocketCloseCode.Abnormal)
                ? WebSocketCloseStatus.Empty
                : (WebSocketCloseStatus)(int)code;

            try
            {
                await m_Socket.CloseOutputAsync(status, string.Empty, m_CancellationToken).ConfigureAwait(false);
            }
            catch (Exception)
            {
                // peer may already be gone -- OnClose still reports the received code
            }
        }
    }

    /// <summary>
    /// Factory for creating WebSocket instances.
    /// </summary>
    public static class WebSocketFactory
    {
        /// <summary>
        /// Create WebSocket client instance
        /// </summary>
        /// <returns>The WebSocket instance.</returns>
        /// <param name="url">WebSocket valid URL.</param>
        public static WebSocket CreateInstance(string url)
        {
            return new WebSocket(url);
        }
    }
}

#endif

using System.Net;
using System.Net.Sockets;
using System.Net.WebSockets;
using NativeWebSocket;
using Client = NativeWebSocket.WebSocket;
using Kind = System.Net.WebSockets.WebSocketMessageType;

static class Program
{
    static void Check(bool condition, string message)
    {
        if (!condition) throw new Exception(message);
    }

    static async Task MustFail(Task task)
    {
        try { await task.WaitAsync(TimeSpan.FromSeconds(3)); }
        catch (Exception e) when (e is IOException or OperationCanceledException) { return; }
        throw new Exception("Write succeeded unexpectedly.");
    }

    static async Task Queue()
    {
        var socket = new SlowSocket();
        var writer = new SocketWriter(socket, default);
        var first = writer.Send(new byte[] { 1 }, Kind.Text);
        var second = writer.Send(new byte[] { 2 }, Kind.Binary);
        var third = writer.Send(new byte[] { 3 }, Kind.Text);
        var close = writer.FinishAsync();
        Check(!second.IsCompleted && !third.IsCompleted && !close.IsCompleted, "Premature completion");
        socket.Gate.SetResult(true);
        await Task.WhenAll(first, second, third, close);
        Check(socket.Log.SequenceEqual(new[] { (1, Kind.Text), (2, Kind.Binary), (3, Kind.Text) }), "Wrong order or kind");
        Console.WriteLine("OK mixed FIFO, write completion and graceful close");
    }

    static async Task Failure()
    {
        foreach (var failAt in new[] { 1, 2, 3 })
        {
            var socket = new SlowSocket { FailAt = failAt };
            var writer = new SocketWriter(socket, default);
            var first = writer.Send(new byte[] { 1 }, Kind.Text);
            var second = writer.Send(new byte[] { 2 }, Kind.Binary);
            var third = writer.Send(new byte[] { 3 }, Kind.Text);
            var close = writer.FinishAsync();
            if (failAt == 1) socket.Gate.SetException(new IOException());
            else socket.Gate.SetResult(true);
            var writes = new[] { first, second, third };
            for (int i = 0; i < writes.Length; ++i)
            {
                if (i + 1 < failAt) await writes[i];
                else await MustFail(writes[i]);
            }
            await MustFail(close);
            Check(socket.Log.Count == failAt, "Sent after failure");
            try { writer.Send(new byte[1], Kind.Text).GetAwaiter().GetResult(); throw new Exception("Accepted a late send"); }
            catch (WebSocketInvalidStateException) { }
        }
        var broken = new SlowSocket { ThrowImmediately = true };
        var failed = new SocketWriter(broken, default);
        try { await failed.Send(new byte[1], Kind.Text); throw new Exception("Missing failure"); }
        catch (IOException) { }
        Check(broken.Aborted, "Synchronous failure left socket open");

        var stalled = new SlowSocket();
        var output = new SocketWriter(stalled, default);
        var active = output.Send(new byte[1], Kind.Binary);
        var pending = output.Send(new byte[1], Kind.Text);
        output.Stop(new OperationCanceledException());
        stalled.Abort();
        await MustFail(active);
        await MustFail(pending);
        Check(stalled.Log.Count == 1, "Replayed after abort");
        Console.WriteLine("OK sync/async failure, abort, no replay");
    }

    static async Task Race()
    {
        for (int i = 0; i < 10000; ++i)
        {
            var socket = new SlowSocket();
            var writer = new SocketWriter(socket, default);
            var first = writer.Send(new byte[] { 1 }, Kind.Text);
            var release = Task.Run(() => socket.Gate.SetResult(true));
            var second = writer.Send(new byte[] { 2 }, Kind.Text);
            await Task.WhenAll(first, release, second, writer.FinishAsync());
            Check(socket.Log.Count == 2, "Stranded message");
        }
        Console.WriteLine("OK 10000 send/idle transitions");
    }

    static async Task Loopback()
    {
        using var port = new TcpListener(IPAddress.Loopback, 0);
        port.Start();
        var endpoint = port.LocalEndpoint.ToString();
        port.Stop();
        using var http = new HttpListener();
        http.Prefixes.Add($"http://{endpoint}/");
        http.Start();
        using var client = new Client(new SynchronizationContext(), $"ws://{endpoint}/");
        var received = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var opened = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var closed = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        int errors = 0, count = 0;
        client.OnOpen += () => opened.TrySetResult(true);
        client.OnClose += _ => closed.TrySetResult(true);
        client.OnError += _ => Interlocked.Increment(ref errors);
        client.OnMessageWithKind += (data, kind) =>
        {
            if (++count == 1 && kind == MessageKind.Text) throw new InvalidOperationException();
            received.TrySetResult(count == 2 && kind == MessageKind.Binary && data.SequenceEqual(new byte[] { 1, 2 }));
        };
        var lifetime = client.Connect();
        using var peer = (await (await http.GetContextAsync()).AcceptWebSocketAsync(null)).WebSocket;
        await opened.Task;
        await peer.SendAsync(new ArraySegment<byte>(new byte[] { 65 }), Kind.Text, true, default);
        while (Volatile.Read(ref errors) == 0) await Task.Delay(1);
        await peer.SendAsync(new ArraySegment<byte>(new byte[] { 1 }), Kind.Binary, false, default);
        await peer.SendAsync(new ArraySegment<byte>(new byte[] { 2 }), Kind.Binary, true, default);
        Check(await received.Task && errors == 1, "Dispatch stopped or corrupted message");
        client.Abort();
        await Task.WhenAll(lifetime, closed.Task);
        client.Dispose();
        Console.WriteLine("OK loopback, throwing callback, fragmented binary, abort and dispose");
    }

    static async Task Main()
    {
        foreach (var test in new Func<Task>[] { Queue, Failure, Race, Loopback })
            await test().WaitAsync(TimeSpan.FromSeconds(15));
    }
}

sealed class SlowSocket : System.Net.WebSockets.WebSocket
{
    public readonly TaskCompletionSource<bool> Gate = new(TaskCreationOptions.RunContinuationsAsynchronously);
    public readonly List<(int, Kind)> Log = new();
    public bool ThrowImmediately;
    public int FailAt;
    public bool Aborted;
    public override Task SendAsync(ArraySegment<byte> buffer, Kind type, bool end, CancellationToken token)
    {
        if (ThrowImmediately) throw new IOException();
        Log.Add((buffer[0], type));
        if (Log.Count == 1) return Gate.Task;
        return Log.Count == FailAt ? Task.FromException(new IOException()) : Task.CompletedTask;
    }
    public override void Abort() { Aborted = true; Gate.TrySetCanceled(); }
    public override System.Net.WebSockets.WebSocketState State => System.Net.WebSockets.WebSocketState.Open;
    public override WebSocketCloseStatus? CloseStatus => null;
    public override string CloseStatusDescription => "";
    public override string SubProtocol => "";
    public override void Dispose() => Abort();
    public override Task CloseAsync(WebSocketCloseStatus status, string reason, CancellationToken token) => throw new NotSupportedException();
    public override Task CloseOutputAsync(WebSocketCloseStatus status, string reason, CancellationToken token) => throw new NotSupportedException();
    public override Task<WebSocketReceiveResult> ReceiveAsync(ArraySegment<byte> buffer, CancellationToken token) => throw new NotSupportedException();
}

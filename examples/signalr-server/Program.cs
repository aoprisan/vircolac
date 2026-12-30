// The server that signalr_selfcheck talks to: `dotnet run --project examples/signalr-server`.
// It speaks JSON and MessagePack.
// /blocked refuses WebSockets, and /polls only knows long polling.
// Hubs: /check for everyone, /secret for the token "let-me-in", /away sends clients on to /secret.
using System.Runtime.CompilerServices;
using System.Threading.Channels;
using Microsoft.AspNetCore.Http.Connections;
using Microsoft.AspNetCore.SignalR;

var builder = WebApplication.CreateBuilder(args);
builder.Logging.SetMinimumLevel(LogLevel.Error);
builder.Services.AddSignalR(o => o.MaximumParallelInvocationsPerClient = 100).AddMessagePackProtocol();
var app = builder.Build();

app.Use(async (context, next) =>
{
    // Like a proxy that knows nothing of WebSockets.
    if (context.Request.Path.StartsWithSegments("/blocked") && context.Request.Headers.Upgrade == "websocket")
    {
        context.Response.StatusCode = 403;
        return;
    }
    if (context.Request.Path.StartsWithSegments("/secret") && context.Request.Headers.Authorization != "Bearer let-me-in")
    {
        context.Response.StatusCode = 401;
        return;
    }
    await next();
});
app.MapPost("/away/negotiate", (HttpContext context) => new
{
    url = $"{context.Request.Scheme}://{context.Request.Host}/secret?from=away",
    accessToken = "let-me-in",
});
app.MapHub<CheckHub>("/check", o => o.AllowStatefulReconnects = true);
app.MapHub<CheckHub>("/secret");
app.MapHub<CheckHub>("/blocked", o => o.AllowStatefulReconnects = true);
app.MapHub<CheckHub>("/polls", o => o.Transports = HttpTransportType.LongPolling);
app.Run();

class CheckHub : Hub
{
    static int noted;

    public int Add(int a, int b) => a + b;
    public string Echo(string text) => text;
    // Values that JSON doesn't have, or that .NET is strict about.
    public byte[] Reversed(byte[] bytes) => bytes.Reverse().ToArray();
    public DateTime NextDay(DateTime day) => day.AddDays(1);
    public DateTime FirstMoment() => DateTime.SpecifyKind(DateTime.MinValue, DateTimeKind.Utc);
    public double Half(double x) => x / 2;
    public float Tenth() => 0.1f;
    public long[] Extremes() => [long.MinValue, -1, 0, long.MaxValue];
    public ulong Largest() => ulong.MaxValue;
    public Dictionary<int, string> Names() => new() { [1] = "one", [-2] = "minus two" };
    public Place Move(Place p) => p with { X = p.X + 1 };
    public Task SendBytes(int count) => Clients.Caller.SendAsync("Bytes", new byte[count], DateTime.UnixEpoch);

    public string Id() => Context.ConnectionId;
    public string? Query(string name) => Context.GetHttpContext()!.Request.Query[name];
    public string? Header(string name) => Context.GetHttpContext()!.Request.Headers[name];
    public void Nothing() { }
    public int Fail() => throw new HubException("on purpose");
    public void Note() => Interlocked.Increment(ref noted);
    public int Noted() => noted;

    public Task Slow() => Task.Delay(1_000);

    public async IAsyncEnumerable<int> Count(int to, int pause, [EnumeratorCancellation] CancellationToken cancelled)
    {
        for (var i = 0; i < to; i++)
        {
            if (pause > 0) await Task.Delay(pause, cancelled);
            yield return i;
        }
    }

    public async IAsyncEnumerable<int> Break(int after)
    {
        for (var i = 0; i < after; i++) yield return i;
        await Task.Yield();
        throw new HubException("out of data");
    }

    // Streams from the client.
    static int cutOff;

    public async Task<long> Sum(int start, IAsyncEnumerable<int> numbers)
    {
        long sum = start;
        try
        {
            await foreach (var n in numbers) sum += n;
        }
        catch (Exception e)
        {
            Interlocked.Increment(ref cutOff);
            throw new HubException($"cut off after {sum}: {e.Message}");
        }
        return sum;
    }

    /// How many streams have ended with an error.
    public int CutOff() => cutOff;

    public async Task<string> Pair(ChannelReader<string> words, IAsyncEnumerable<int> numbers)
    {
        var text = "";
        await foreach (var w in words.ReadAllAsync()) text += w;
        await foreach (var n in numbers) text += n;
        return text;
    }

    public async Task<int> First(IAsyncEnumerable<int> numbers)
    {
        await foreach (var n in numbers) return n;
        return -1;
    }

    public async Task<int> SlowCount(IAsyncEnumerable<int> numbers, int pause)
    {
        var count = 0;
        await foreach (var _ in numbers)
        {
            await Task.Delay(pause);
            count++;
        }
        return count;
    }

    public async IAsyncEnumerable<byte[]> Reverse(IAsyncEnumerable<byte[]> pieces)
    {
        await foreach (var p in pieces) yield return p.Reverse().ToArray();
    }

    public Task Join(string group) => Groups.AddToGroupAsync(Context.ConnectionId, group);
    public Task Say(string group, string text) => Clients.Group(group).SendAsync("Said", text);

    /// Calls the client that called, and returns what it answers.
    public Task<string> Ask(string text) => Clients.Caller.InvokeAsync<string>("Answer", text, Context.ConnectionAborted);

    public void HangUp() => Context.Abort();
    /// Cuts the connection without a word, as a broken network does.
    public void Cut() => Context.GetHttpContext()!.Abort();
}

public record Place(string Name, int X, double[] Marks);

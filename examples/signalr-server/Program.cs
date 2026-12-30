// The server that signalr_selfcheck talks to: `dotnet run --project examples/signalr-server`.
// It speaks JSON and MessagePack.
// Hubs: /check for everyone, /secret for the token "let-me-in", /away sends clients on to /secret.
using System.Runtime.CompilerServices;
using Microsoft.AspNetCore.SignalR;

var builder = WebApplication.CreateBuilder(args);
builder.Logging.SetMinimumLevel(LogLevel.Error);
builder.Services.AddSignalR(o => o.MaximumParallelInvocationsPerClient = 100).AddMessagePackProtocol();
var app = builder.Build();

app.Use(async (context, next) =>
{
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
app.MapHub<CheckHub>("/check");
app.MapHub<CheckHub>("/secret");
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

    public Task Join(string group) => Groups.AddToGroupAsync(Context.ConnectionId, group);
    public Task Say(string group, string text) => Clients.Group(group).SendAsync("Said", text);

    /// Calls the client that called, and returns what it answers.
    public Task<string> Ask(string text) => Clients.Caller.InvokeAsync<string>("Answer", text, Context.ConnectionAborted);

    public void HangUp() => Context.Abort();
}

public record Place(string Name, int X, double[] Marks);

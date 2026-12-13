using System.Globalization;
using System.Net;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Text.Json;
using System.Text.Json.Serialization;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using StackExchange.Redis;
using TaskForge;
using Testcontainers.PostgreSql;
using Testcontainers.Redis;

namespace TaskForge.Tests;

public sealed class IntegrationTests : IClassFixture<RuntimeFixture>
{
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web)
    {
        Converters = { new JsonStringEnumConverter() }
    };
    private readonly RuntimeFixture _runtime;

    public IntegrationTests(RuntimeFixture runtime) => _runtime = runtime;

    [Fact]
    public async Task SubmissionRequiresCredentialsAndARegisteredPayload()
    {
        using var anonymous = _runtime.Api.CreateClient();
        Assert.Equal(HttpStatusCode.Unauthorized, (await anonymous.GetAsync("/api/jobs")).StatusCode);
        using var reader = _runtime.Client(operatorAccess: false);
        Assert.Equal(HttpStatusCode.Forbidden, (await reader.PostAsJsonAsync("/api/jobs", Cpu(10))).StatusCode);
        using var client = _runtime.Client();
        Assert.Equal(HttpStatusCode.BadRequest, (await client.PostAsJsonAsync("/api/jobs", Cpu(0))).StatusCode);
        Assert.Equal(HttpStatusCode.BadRequest, (await client.PostAsJsonAsync("/api/jobs",
            new { type = "shell", parameters = new { command = "echo" } })).StatusCode);
        Assert.Equal(HttpStatusCode.BadRequest, (await client.GetAsync("/api/jobs?page=0")).StatusCode);

        var response = await client.PostAsJsonAsync("/api/jobs", Cpu(10));
        Assert.Equal(HttpStatusCode.Created, response.StatusCode);
        Assert.NotNull(response.Headers.Location);
        Assert.Equal(HttpStatusCode.OK, (await client.GetAsync(response.Headers.Location)).StatusCode);
    }

    [Fact]
    public async Task ConcurrentSubmissionsUseOneJobAndRejectKeyReuseWithDifferentInput()
    {
        using var client = _runtime.Client();
        var key = Guid.NewGuid().ToString();
        async Task<HttpResponseMessage> SendAsync(int iterations)
        {
            using var request = new HttpRequestMessage(HttpMethod.Post, "/api/jobs") { Content = JsonContent.Create(Cpu(iterations)) };
            request.Headers.Add("Idempotency-Key", key);
            return await client.SendAsync(request);
        }
        var responses = await Task.WhenAll(Enumerable.Range(0, 12).Select(_ => SendAsync(10)));
        Assert.Single(responses, response => response.StatusCode == HttpStatusCode.Created);
        Assert.All(responses, response => Assert.Contains(response.StatusCode, new[] { HttpStatusCode.OK, HttpStatusCode.Created }));
        var ids = await Task.WhenAll(responses.Select(async response => (await ReadJobAsync(response)).Id));
        Assert.Single(ids.Distinct());
        Assert.Equal(HttpStatusCode.Conflict, (await SendAsync(20)).StatusCode);
    }

    [Fact]
    public async Task ScheduledJobCanBeCancelledBeforeItIsEligible()
    {
        using var client = _runtime.Client();
        var submitted = await SubmitAsync(client, new
        {
            type = "cpu", parameters = new { iterations = 10 }, scheduledAt = DateTimeOffset.UtcNow.AddMinutes(2)
        });
        var response = await client.PostAsync($"/api/jobs/{submitted.Id}/cancel", null);
        Assert.Equal(HttpStatusCode.Accepted, response.StatusCode);
        var cancelled = await ReadJobAsync(response);
        Assert.Equal(JobState.Cancelled, cancelled.State);
        Assert.Equal(0, cancelled.Attempts);
    }

    [Fact]
    public async Task ScheduledHandlersUseTheirPriorityStreamsAndReturnResults()
    {
        using var client = _runtime.Client();
        using var bitmap = new SkiaSharp.SKBitmap(20, 10);
        bitmap.Erase(SkiaSharp.SKColors.Green);
        using var png = bitmap.Encode(SkiaSharp.SKEncodedImageFormat.Png, 100);
        var image = Convert.ToBase64String(png.AsSpan());
        var release = DateTimeOffset.UtcNow.AddSeconds(2);
        var workload = new (string Type, Priority Priority, object Parameters, string Field, string Expected)[]
        {
            ("checksum", Priority.Low, new { base64 = "YWJj" }, "sha256",
                "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"),
            ("csv", Priority.Normal, new { csv = "amount\n12.5\n7.5" }, "total", "20"),
            ("image-resize", Priority.High, new { base64 = image, width = 10, height = 10 }, "height", "5"),
            ("cpu", Priority.Normal, new { iterations = 100 }, "iterations", "100"),
            ("report", Priority.High, new { title = "Report", values = new[] { 1, 5 } }, "average", "3")
        };
        var jobs = await Task.WhenAll(workload.Select(item => SubmitAsync(client, new
        {
            type = item.Type, priority = item.Priority.ToString(), parameters = item.Parameters, scheduledAt = release
        })));
        var redis = _runtime.Api.Services.GetRequiredService<IConnectionMultiplexer>().GetDatabase();
        await WaitAsync(async () =>
        {
            foreach (var group in jobs.GroupBy(job => job.Priority))
            {
                var stream = await redis.StreamRangeAsync($"taskforge:{group.Key}");
                var publishedIds = stream.Select(entry => entry["job"].ToString()).ToHashSet();
                if (group.Any(job => !publishedIds.Contains(job.Id.ToString()))) return false;
            }
            return true;
        });
        using var worker = _runtime.CreateWorker(concurrency: 1);
        await worker.StartAsync();
        try
        {
            var claims = new List<(long Id, Priority Priority)>();
            foreach (var (job, item) in jobs.Zip(workload))
            {
                await WaitAsync(async () => (await DetailsAsync(client, job.Id)).Job.State == JobState.Completed);
                var result = (await DetailsAsync(client, job.Id)).Result!.Value.GetProperty(item.Field);
                var value = result.ValueKind == JsonValueKind.Number
                    ? result.GetDecimal().ToString("G29", CultureInfo.InvariantCulture)
                    : result.GetString();
                Assert.Equal(item.Expected, value);
                var events = await client.GetFromJsonAsync<JobEvent[]>($"/api/jobs/{job.Id}/logs", Json);
                var queued = Assert.Single(events!, entry => entry.State == JobState.Queued);
                Assert.True(queued.At >= job.DueAt);
                var claim = Assert.Single(events!, entry => entry.State == JobState.Running);
                claims.Add((claim.Id, item.Priority));
            }
            Assert.Equal(new[] { Priority.High, Priority.High, Priority.Normal, Priority.Normal, Priority.Low },
                claims.OrderBy(claim => claim.Id).Select(claim => claim.Priority));
        }
        finally { await worker.StopAsync(); }
    }

    [Fact]
    public async Task RedisDeliversWorkToConcurrentSlotsAndRunningJobCancels()
    {
        using var client = _runtime.Client();
        using var worker = _runtime.CreateWorker();
        await worker.StartAsync();
        try
        {
            var jobs = await Task.WhenAll(SubmitAsync(client, Cpu(1_000_000_000)), SubmitAsync(client, Cpu(1_000_000_000)));
            await WaitAsync(async () =>
            {
                var details = await Task.WhenAll(jobs.Select(job => DetailsAsync(client, job.Id)));
                return details.All(detail => detail.Job.State == JobState.Running);
            });
            Assert.Equal(HttpStatusCode.Accepted, (await client.PostAsync($"/api/jobs/{jobs[0].Id}/cancel", null)).StatusCode);
            await WaitAsync(async () => (await DetailsAsync(client, jobs[0].Id)).Job.State == JobState.Cancelled);
            await WaitAsync(async () => (await DetailsAsync(client, jobs[1].Id)).Job.State == JobState.Completed);
            var completed = await DetailsAsync(client, jobs[1].Id);
            Assert.Equal(1, completed.Job.Attempts);
            Assert.Equal(1_000_000_000, completed.Result!.Value.GetProperty("iterations").GetInt32());
            var snapshot = await client.GetFromJsonAsync<SystemSnapshot>("/api/metrics", Json);
            Assert.NotNull(snapshot);
            Assert.True(snapshot.States[JobState.Completed] >= 1);
            Assert.True(snapshot.LastFiveMinutes.P95LatencyMs > 0);
        }
        finally { await worker.StopAsync(); }
    }

    [Fact]
    public async Task RedisPublicationDeduplicatesAndCanRebuildALostStream()
    {
        var connection = _runtime.Api.Services.GetRequiredService<IConnectionMultiplexer>();
        var prefix = $"streams-test-{Guid.NewGuid():N}";
        var queue = new StreamQueue(connection, new ForgeOptions { StreamPrefix = prefix });
        await queue.EnsureAsync();
        var redis = connection.GetDatabase();
        var stream = $"{prefix}:High";
        var id = Guid.NewGuid();
        var epoch = Guid.NewGuid();
        await Task.WhenAll(queue.PublishAsync(Priority.High, id, epoch), queue.PublishAsync(Priority.High, id, epoch));
        Assert.Equal(1, await redis.StreamLengthAsync(stream));

        await redis.KeyDeleteAsync(stream);
        await queue.PublishAsync(Priority.High, id, epoch);
        await queue.EnsureAsync();
        var entry = Assert.Single(await queue.ReadAsync(Priority.High, "test"));
        Assert.Contains(entry.Values, value => value.Name == "job" && value.Value == id.ToString());
        await queue.AcknowledgeAsync(Priority.High, entry.Id, epoch.ToString());
        Assert.Equal(0, await redis.StreamLengthAsync(stream));
        Assert.Equal(0, await redis.HashLengthAsync($"{stream}:deliveries"));
    }

    [Fact]
    public async Task ExpiredLeaseRecoversEvenWithAnUnacknowledgedDelivery()
    {
        using var client = _runtime.Client();
        var submitted = await SubmitAsync(client, Cpu(100));
        var factory = _runtime.Api.Services.GetRequiredService<IDbContextFactory<ForgeDb>>();
        var queue = _runtime.Api.Services.GetRequiredService<StreamQueue>();
        await queue.EnsureAsync();
        await WaitAsync(async () => (await DetailsAsync(client, submitted.Id)).Job.State == JobState.Queued);
        var seen = false;
        await WaitAsync(async () =>
        {
            var messages = await queue.ReadAsync(Priority.Normal, "crashed-test");
            seen = messages.Any(entry => entry.Values.Any(value => value.Name == "job" && value.Value == submitted.Id.ToString()));
            return seen;
        });
        await using (var db = await factory.CreateDbContextAsync())
        {
            var job = await db.Jobs.SingleAsync(job => job.Id == submitted.Id);
            job.Move(JobState.Running, DateTimeOffset.UtcNow.AddSeconds(-5), "Execution started.", "crashed-test");
            job.LeaseUntil = DateTimeOffset.UtcNow.AddMilliseconds(-1);
            await db.SaveChangesAsync();
        }
        await WaitAsync(async () => (await DetailsAsync(client, submitted.Id)).Job.State == JobState.Retrying);

        using var worker = _runtime.CreateWorker();
        await worker.StartAsync();
        try
        {
            await WaitAsync(async () => (await DetailsAsync(client, submitted.Id)).Job.State == JobState.Completed);
            var detail = await DetailsAsync(client, submitted.Id);
            Assert.Equal(2, detail.Job.Attempts);
            var events = await client.GetFromJsonAsync<JobEvent[]>($"/api/jobs/{submitted.Id}/logs", Json);
            Assert.Contains(events!, item => item.State == JobState.Retrying && item.Message == "Worker lease expired.");
        }
        finally { await worker.StopAsync(); }
    }

    [Fact]
    public async Task TimeoutsRetryAndThenDeadLetterAndAllowManualRetry()
    {
        using var client = _runtime.Client();
        using var worker = _runtime.CreateWorker();
        await worker.StartAsync();
        var submitted = await SubmitAsync(client, new
        {
            type = "cpu", parameters = new { iterations = 2_000_000_000 }, timeoutSeconds = 1, maxAttempts = 2
        });
        try
        {
            await WaitAsync(async () => (await DetailsAsync(client, submitted.Id)).Job.State == JobState.DeadLettered);
            var dead = (await DetailsAsync(client, submitted.Id)).Job;
            Assert.Equal(2, dead.Attempts);
            Assert.Equal("Execution timed out.", dead.Error);
        }
        finally { await worker.StopAsync(); }

        var manual = await client.PostAsync($"/api/jobs/{submitted.Id}/retry", null);
        Assert.Equal(HttpStatusCode.Accepted, manual.StatusCode);
        Assert.Equal(JobState.Retrying, (await ReadJobAsync(manual)).State);
        Assert.Equal(HttpStatusCode.Accepted, (await client.PostAsync($"/api/jobs/{submitted.Id}/cancel", null)).StatusCode);
    }

    private static object Cpu(int iterations) => new { type = "cpu", parameters = new { iterations } };

    private static async Task<JobSummary> SubmitAsync(HttpClient client, object body)
    {
        var response = await client.PostAsJsonAsync("/api/jobs", body);
        Assert.Equal(HttpStatusCode.Created, response.StatusCode);
        return await ReadJobAsync(response);
    }

    private static async Task<JobSummary> ReadJobAsync(HttpResponseMessage response)
        => (await response.Content.ReadFromJsonAsync<JobSummary>(Json))!;

    private static async Task<JobDetails> DetailsAsync(HttpClient client, Guid id)
        => (await client.GetFromJsonAsync<JobDetails>($"/api/jobs/{id}", Json))!;

    private static async Task WaitAsync(Func<Task<bool>> predicate)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(25));
        while (!await predicate()) await Task.Delay(35, timeout.Token);
    }
}

public sealed class RuntimeFixture : IAsyncLifetime
{
    private const string Operator = "test-taskforge-operator";
    private const string Reader = "test-taskforge-reader";
    private readonly PostgreSqlContainer _postgres = new PostgreSqlBuilder("postgres:17-alpine").Build();
    private readonly RedisContainer _redis = new RedisBuilder("redis:7.4-alpine").Build();
    private readonly Dictionary<string, string?> _previous = [];
    private readonly ForgeOptions _options = new() { Concurrency = 2, LeaseSeconds = 4, RepublishSeconds = 2, PollMilliseconds = 20 };
    public WebApplicationFactory<Program> Api { get; } = new();

    public async Task InitializeAsync()
    {
        await Task.WhenAll(_postgres.StartAsync(), _redis.StartAsync());
        foreach (var (key, value) in new Dictionary<string, string>
        {
            ["ConnectionStrings__Postgres"] = _postgres.GetConnectionString(),
            ["ConnectionStrings__Redis"] = _redis.GetConnectionString(),
            ["Auth__OperatorToken"] = Operator,
            ["Auth__ReaderToken"] = Reader,
            ["Forge__Role"] = "api",
            ["Forge__PollMilliseconds"] = _options.PollMilliseconds.ToString(),
            ["Forge__RepublishSeconds"] = _options.RepublishSeconds.ToString()
        })
        {
            _previous[key] = Environment.GetEnvironmentVariable(key);
            Environment.SetEnvironmentVariable(key, value);
        }
    }

    public HttpClient Client(bool operatorAccess = true)
    {
        var client = Api.CreateClient();
        client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", operatorAccess ? Operator : Reader);
        return client;
    }

    public IHost CreateWorker(int? concurrency = null)
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton(new ForgeOptions
        {
            Concurrency = concurrency ?? _options.Concurrency,
            LeaseSeconds = _options.LeaseSeconds,
            RepublishSeconds = _options.RepublishSeconds,
            PollMilliseconds = _options.PollMilliseconds
        });
        builder.Services.AddDbContextFactory<ForgeDb>(options => options.UseNpgsql(_postgres.GetConnectionString()));
        builder.Services.AddSingleton<IConnectionMultiplexer>(_ => ConnectionMultiplexer.Connect(_redis.GetConnectionString()));
        builder.Services.AddSingleton<StreamQueue>();
        builder.Services.AddHostedService<Worker>();
        return builder.Build();
    }

    public async Task DisposeAsync()
    {
        await Api.DisposeAsync();
        foreach (var (key, value) in _previous) Environment.SetEnvironmentVariable(key, value);
        await Task.WhenAll(_postgres.DisposeAsync().AsTask(), _redis.DisposeAsync().AsTask());
    }
}

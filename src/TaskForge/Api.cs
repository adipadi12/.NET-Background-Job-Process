using System.Security.Cryptography;
using System.Text.Json;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.SignalR;
using Microsoft.EntityFrameworkCore;
using Npgsql;

namespace TaskForge;

public sealed record Submission(string Type, JsonElement Parameters, Priority Priority = Priority.Normal,
    DateTimeOffset? ScheduledAt = null, int MaxAttempts = 3, int TimeoutSeconds = 30);

public sealed record JobSummary(Guid Id, string Type, Priority Priority, JobState State, int Attempts,
    int MaxAttempts, DateTimeOffset CreatedAt, DateTimeOffset DueAt, DateTimeOffset? StartedAt,
    DateTimeOffset? FinishedAt, bool CancelRequested, string? Error);

public sealed record JobPage(IReadOnlyList<JobSummary> Items, int Page, int PageSize, int Total);
public sealed record JobDetails(JobSummary Job, JsonElement? Result, string? WorkerId);
public sealed record WorkerStatus(string Id, int Concurrency, int Active, DateTimeOffset SeenAt, bool Available);
public sealed record ThroughputPoint(DateTimeOffset At, long Completed);
public sealed record WindowMetrics(long Completed, long Finished, long Failed, double AverageLatencyMs,
    double P95LatencyMs, double AverageDurationMs, double AverageQueueWaitMs);
public sealed record SystemSnapshot(Dictionary<JobState, int> States, int QueueDepth,
    double JobsPerSecond, double FailureRate, double WorkerUtilization, WindowMetrics LastFiveMinutes,
    IReadOnlyList<ThroughputPoint> Throughput);

public static class ForgeApi
{
    public static void MapForgeApi(this WebApplication app)
    {
        var api = app.MapGroup("/api").RequireAuthorization();
        var jobs = api.MapGroup("/jobs").WithTags("Jobs");
        jobs.MapPost("/", SubmitAsync).RequireAuthorization("operator")
            .Produces<JobSummary>(201).Produces<JobSummary>().ProducesProblem(400).ProducesProblem(409);
        jobs.MapGet("/", ListAsync).Produces<JobPage>().ProducesProblem(400);
        jobs.MapGet("/{id:guid}", DetailAsync).WithName("JobDetail").Produces<JobDetails>().Produces(404);
        jobs.MapGet("/{id:guid}/logs", LogsAsync).Produces<JobEvent[]>().ProducesProblem(400).Produces(404);
        jobs.MapPost("/{id:guid}/cancel", CancelAsync).RequireAuthorization("operator")
            .Produces<JobSummary>(202).Produces(404).ProducesProblem(409);
        jobs.MapPost("/{id:guid}/retry", RetryAsync).RequireAuthorization("operator")
            .Produces<JobSummary>(202).Produces(404).ProducesProblem(409);
        api.MapGet("/workers", WorkersAsync).WithTags("Operations");
        api.MapGet("/metrics", MetricsAsync).WithTags("Operations");
        app.MapHub<MonitorHub>("/hubs/monitor").RequireAuthorization();
    }

    private static async Task<IResult> SubmitAsync(Submission request, HttpRequest http,
        [FromHeader(Name = "Idempotency-Key")] string? idempotencyKey, ForgeDb db, CancellationToken token)
    {
        var now = DateTimeOffset.UtcNow;
        var key = idempotencyKey ?? "";
        var hasKey = http.Headers.ContainsKey("Idempotency-Key");
        if (hasKey && (key.Length is < 1 or > 128 || key.Any(ch => !char.IsAsciiLetterOrDigit(ch) && ch is not ('-' or '_' or '.'))))
            return Problem(400, "Use 1–128 ASCII letters, digits, dashes, underscores or dots for Idempotency-Key.");
        if (string.IsNullOrEmpty(request.Type) || !Enum.IsDefined(request.Priority) ||
            request.MaxAttempts is < 1 or > 10 || request.TimeoutSeconds is < 1 or > 300 ||
            request.ScheduledAt > now.AddYears(1))
            return Problem(400, "Specify a job type, valid priority, 1–10 attempts, a 1–300 second timeout and a schedule within one year.");

        try { JobHandlers.Validate(request.Type, request.Parameters); }
        catch (JobInputException exception) { return Problem(400, exception.Message); }

        var parameters = request.Parameters.EnumerateObject().OrderBy(item => item.Name, StringComparer.Ordinal)
            .ToDictionary(item => item.Name, item => item.Value);
        var payload = JsonSerializer.Serialize(parameters);
        var schedule = request.ScheduledAt?.ToUniversalTime();
        var fingerprint = Convert.ToHexString(SHA256.HashData(JsonSerializer.SerializeToUtf8Bytes(
            new { request.Type, Payload = payload, request.Priority, ScheduledAt = schedule, request.MaxAttempts, request.TimeoutSeconds })));
        if (hasKey && await FindByKeyAsync(db, key, token) is { } existing)
            return Replay(existing, fingerprint);

        var job = new Job
        {
            Type = request.Type, Payload = payload, Fingerprint = fingerprint, IdempotencyKey = hasKey ? key : null,
            CreatedAt = now, DueAt = schedule > now ? schedule.Value : now, Priority = request.Priority,
            TimeoutSeconds = request.TimeoutSeconds, MaxAttempts = request.MaxAttempts
        };
        job.Log(now, "Job submitted.");
        db.Jobs.Add(job);
        try { await db.SaveChangesAsync(token); }
        catch (DbUpdateException exception) when (hasKey &&
            exception.InnerException is PostgresException { SqlState: PostgresErrorCodes.UniqueViolation })
        {
            db.ChangeTracker.Clear();
            var winner = await FindByKeyAsync(db, key, token);
            if (winner is null) throw;
            return Replay(winner, fingerprint);
        }
        return Results.CreatedAtRoute("JobDetail", new { id = job.Id }, Summary(job));
    }

    private static Task<Job?> FindByKeyAsync(ForgeDb db, string key, CancellationToken token)
        => db.Jobs.AsNoTracking().SingleOrDefaultAsync(job => job.IdempotencyKey == key, token);

    private static IResult Replay(Job job, string fingerprint) => job.Fingerprint == fingerprint
        ? Results.Ok(Summary(job)) : Problem(409, "Idempotency key already belongs to a different submission.");

    private static async Task<IResult> ListAsync(ForgeDb db, CancellationToken token, JobState? state = null,
        Priority? priority = null, string? type = null, int page = 1, int pageSize = 25)
    {
        if (page is < 1 or > 100_000 || pageSize is < 1 or > 100 ||
            (state.HasValue && !Enum.IsDefined(state.Value)) ||
            (priority.HasValue && !Enum.IsDefined(priority.Value)) || type?.Length > 32)
            return Problem(400, "Specify valid filters, page 1–100000 and pageSize 1–100.");
        var query = db.Jobs.AsNoTracking();
        if (state.HasValue) query = query.Where(job => job.State == state);
        if (priority.HasValue) query = query.Where(job => job.Priority == priority);
        if (type is not null) query = query.Where(job => job.Type == type);
        var total = await query.CountAsync(token);
        var items = await query.OrderByDescending(job => job.CreatedAt).ThenByDescending(job => job.Id)
            .Skip((page - 1) * pageSize).Take(pageSize)
            .Select(job => new JobSummary(job.Id, job.Type, job.Priority, job.State, job.Attempts, job.MaxAttempts,
                job.CreatedAt, job.DueAt, job.StartedAt, job.FinishedAt, job.CancelRequested, job.Error)).ToListAsync(token);
        return Results.Ok(new JobPage(items, page, pageSize, total));
    }

    private static async Task<IResult> DetailAsync(Guid id, ForgeDb db, CancellationToken token)
    {
        var job = await db.Jobs.AsNoTracking().SingleOrDefaultAsync(item => item.Id == id, token);
        return job is null ? Results.NotFound() : Results.Ok(new JobDetails(Summary(job),
            job.Result is null ? null : JsonSerializer.Deserialize<JsonElement>(job.Result), job.WorkerId));
    }

    private static async Task<IResult> LogsAsync(Guid id, ForgeDb db, CancellationToken token, long after = 0, int limit = 100)
    {
        if (after < 0 || limit is < 1 or > 100) return Problem(400, "Specify a nonnegative cursor and limit 1–100.");
        if (!await db.Jobs.AnyAsync(job => job.Id == id, token)) return Results.NotFound();
        return Results.Ok(await db.JobEvents.AsNoTracking().Where(item => item.JobId == id && item.Id > after)
            .OrderBy(item => item.Id).Take(limit).ToListAsync(token));
    }

    private static Task<IResult> CancelAsync(Guid id, ForgeDb db, CancellationToken token)
        => ChangeAsync(id, db, token, (job, now) =>
        {
            if (job.State == JobState.Cancelled) return true;
            if (job.Terminal) return false;
            job.Cancel(now);
            return true;
        });

    private static Task<IResult> RetryAsync(Guid id, ForgeDb db, CancellationToken token)
        => ChangeAsync(id, db, token, (job, now) =>
        {
            if (job.State is not (JobState.Failed or JobState.DeadLettered)) return false;
            job.DueAt = now;
            job.Move(JobState.Retrying, now, "Manual retry requested.");
            return true;
        });

    private static async Task<IResult> ChangeAsync(Guid id, ForgeDb db, CancellationToken token,
        Func<Job, DateTimeOffset, bool> change)
    {
        for (var attempt = 0; attempt < 5; attempt++)
        {
            var job = await db.Jobs.SingleOrDefaultAsync(item => item.Id == id, token);
            if (job is null) return Results.NotFound();
            if (!change(job, DateTimeOffset.UtcNow)) return Problem(409, $"Action is unavailable while job is {job.State}.");
            try { await db.SaveChangesAsync(token); }
            catch (DbUpdateConcurrencyException)
            {
                db.ChangeTracker.Clear();
                continue;
            }
            return Results.Accepted($"/api/jobs/{id}", Summary(job));
        }
        return Problem(409, "Job changed concurrently. Retry the request.");
    }

    private static async Task<List<WorkerStatus>> WorkersAsync(ForgeDb db, CancellationToken token)
    {
        var cutoff = DateTimeOffset.UtcNow.AddSeconds(-8);
        return await db.Workers.AsNoTracking().Where(worker => worker.SeenAt > cutoff.AddDays(-1))
            .OrderByDescending(worker => worker.SeenAt)
            .Select(worker => new WorkerStatus(worker.Id, worker.Concurrency, worker.Active, worker.SeenAt,
                !worker.Stopped && worker.SeenAt > cutoff)).ToListAsync(token);
    }

    private static async Task<SystemSnapshot> MetricsAsync(ForgeDb db, CancellationToken token)
    {
        var now = DateTimeOffset.UtcNow;
        var cutoff = now.AddMinutes(-5);
        var counts = await db.Jobs.GroupBy(job => job.State)
            .Select(group => new { State = group.Key, Count = group.Count() }).ToDictionaryAsync(item => item.State, item => item.Count, token);
        var states = Enum.GetValues<JobState>().ToDictionary(state => state, state => counts.GetValueOrDefault(state));
        var workers = (await WorkersAsync(db, token)).Where(worker => worker.Available).ToArray();
        var window = await db.Database.SqlQuery<WindowMetrics>($"""
            SELECT count(*) FILTER (WHERE "State" = {(int)JobState.Completed}) AS "Completed",
                   count(*) AS "Finished",
                   count(*) FILTER (WHERE "State" IN ({(int)JobState.Failed}, {(int)JobState.DeadLettered})) AS "Failed",
                   COALESCE(avg(extract(epoch FROM ("FinishedAt" - "CreatedAt")) * 1000), 0)::float8 AS "AverageLatencyMs",
                   COALESCE(percentile_cont(0.95) WITHIN GROUP (ORDER BY
                       extract(epoch FROM ("FinishedAt" - "CreatedAt")) * 1000), 0)::float8 AS "P95LatencyMs",
                   (SELECT COALESCE(avg("DurationMs"), 0) FROM "JobEvents" WHERE "At" >= {cutoff}) AS "AverageDurationMs",
                   (SELECT COALESCE(avg("QueueMs"), 0) FROM "JobEvents" WHERE "At" >= {cutoff}) AS "AverageQueueWaitMs"
            FROM "Jobs" WHERE "FinishedAt" >= {cutoff}
            """).SingleAsync(token);
        var buckets = await db.Database.SqlQuery<ThroughputPoint>($"""
            SELECT date_bin(interval '30 seconds', "FinishedAt", TIMESTAMPTZ '2000-01-01') AS "At",
                   count(*) AS "Completed"
            FROM "Jobs" WHERE "State" = {(int)JobState.Completed} AND "FinishedAt" >= {cutoff}
            GROUP BY 1 ORDER BY 1
            """).ToDictionaryAsync(point => point.At, point => point.Completed, token);
        var start = DateTimeOffset.FromUnixTimeSeconds(cutoff.ToUnixTimeSeconds() / 30 * 30);
        var throughput = Enumerable.Range(0, 11).Select(index => start.AddSeconds(index * 30))
            .Select(at => new ThroughputPoint(at, buckets.GetValueOrDefault(at))).ToArray();
        return new SystemSnapshot(states, states[JobState.Queued], window.Completed / 300d,
            window.Finished == 0 ? 0 : (double)window.Failed / window.Finished,
            workers.Length == 0 ? 0 : (double)workers.Sum(worker => worker.Active) / workers.Sum(worker => worker.Concurrency),
            window, throughput);
    }

    private static IResult Problem(int status, string message) => Results.Problem(detail: message, statusCode: status);

    private static JobSummary Summary(Job job) => new(job.Id, job.Type, job.Priority, job.State, job.Attempts,
        job.MaxAttempts, job.CreatedAt, job.DueAt, job.StartedAt, job.FinishedAt, job.CancelRequested, job.Error);
}

public sealed class MonitorHub : Hub;

public sealed class MonitorUpdates(IHubContext<MonitorHub> hub) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken token)
    {
        using var timer = new PeriodicTimer(TimeSpan.FromSeconds(2));
        while (await timer.WaitForNextTickAsync(token))
            await hub.Clients.All.SendAsync("refresh", token);
    }
}

using System.Diagnostics;
using System.Diagnostics.Metrics;
using Microsoft.EntityFrameworkCore;
using StackExchange.Redis;

namespace TaskForge;

public static class ForgeTelemetry
{
    public const string Name = "TaskForge";
    public static readonly ActivitySource Traces = new(Name);
    private static readonly Meter Meter = new(Name);
    public static readonly Counter<long> Outcomes = Meter.CreateCounter<long>("taskforge.attempts");
    public static readonly Histogram<double> Duration = Meter.CreateHistogram<double>("taskforge.attempt.duration", "ms");
    public static readonly Histogram<double> QueueWait = Meter.CreateHistogram<double>("taskforge.queue.wait", "ms");
    public static readonly Histogram<double> EndToEnd = Meter.CreateHistogram<double>("taskforge.job.latency", "ms");
    public static readonly Histogram<double> Utilization = Meter.CreateHistogram<double>("taskforge.worker.utilization", "1");

    public static void RecordOutcome(Job job, DateTimeOffset now)
    {
        var tags = new TagList { { "job.type", job.Type }, { "job.outcome", job.State.ToString() } };
        Outcomes.Add(1, tags);
        Duration.Record((now - job.StartedAt!.Value).TotalMilliseconds, tags);
        if (job.Terminal) EndToEnd.Record((now - job.CreatedAt).TotalMilliseconds, tags);
    }
}

public sealed class StreamQueue(IConnectionMultiplexer connection, ForgeOptions options)
{
    private const string Group = "workers";
    private IDatabase Redis => connection.GetDatabase();
    private RedisKey Key(Priority priority) => $"{options.StreamPrefix}:{priority}";
    public static readonly Priority[] Order = [Priority.High, Priority.Normal, Priority.Low];

    public async Task EnsureAsync()
    {
        foreach (var priority in Order)
        {
            try { await Redis.StreamCreateConsumerGroupAsync(Key(priority), Group, "0-0", createStream: true); }
            catch (RedisServerException exception) when (exception.Message.StartsWith("BUSYGROUP", StringComparison.Ordinal)) { }
        }
    }

    public Task PublishAsync(Priority priority, Guid id, Guid delivery)
        => Redis.ScriptEvaluateAsync("""
            local existing = redis.call('HGET', KEYS[2], ARGV[2])
            if existing and #redis.call('XRANGE', KEYS[1], existing, existing) > 0 then
                return existing
            end
            local entry = redis.call('XADD', KEYS[1], '*', 'job', ARGV[1], 'delivery', ARGV[2])
            redis.call('HSET', KEYS[2], ARGV[2], entry)
            return entry
            """, [Key(priority), PublicationIndex(priority)], [id.ToString(), delivery.ToString()]);

    private RedisKey PublicationIndex(Priority priority) => $"{Key(priority)}:deliveries";

    public Task<StreamEntry[]> ReadAsync(Priority priority, string consumer)
        => Redis.StreamReadGroupAsync(Key(priority), Group, consumer, ">", count: 1);

    public Task<StreamAutoClaimResult> ReclaimAsync(Priority priority, string consumer, RedisValue cursor)
        => Redis.StreamAutoClaimAsync(Key(priority), Group, consumer, options.LeaseSeconds * 1000L, cursor, 1);

    public Task AcknowledgeAsync(Priority priority, RedisValue entry, RedisValue delivery)
        => Redis.ScriptEvaluateAsync("""
            if redis.call('XACK', KEYS[1], ARGV[1], ARGV[2]) == 1 then
                redis.call('XDEL', KEYS[1], ARGV[2])
                if redis.call('HGET', KEYS[2], ARGV[3]) == ARGV[2] then
                    redis.call('HDEL', KEYS[2], ARGV[3])
                end
            end
            """, [Key(priority), PublicationIndex(priority)], [Group, entry, delivery.ToString()]);

}

public static class RetryPolicy
{
    public static TimeSpan Delay(int attempt, double jitter)
        => TimeSpan.FromMilliseconds(Math.Min(60_000, 1000 * Math.Pow(2, attempt - 1)) * (0.5 + jitter * 0.5));

    public static void Fail(Job job, DateTimeOffset now, string reason, bool permanent = false)
    {
        job.Error = reason;
        if (job.CancelRequested)
        {
            job.Error = null;
            job.Move(JobState.Cancelled, now, "Execution cancelled.");
        }
        else if (permanent)
        {
            job.Move(JobState.Failed, now, reason);
        }
        else if (job.CycleAttempts >= job.MaxAttempts)
        {
            job.Move(JobState.DeadLettered, now, reason);
        }
        else
        {
            job.DueAt = now + Delay(job.CycleAttempts, Random.Shared.NextDouble());
            job.Move(JobState.Retrying, now, reason);
        }
    }
}

public sealed class Dispatcher(IDbContextFactory<ForgeDb> factory, StreamQueue queue, ForgeOptions options,
    ILogger<Dispatcher> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken token)
    {
        var interval = TimeSpan.FromMilliseconds(options.PollMilliseconds);
        while (!token.IsCancellationRequested)
        {
            try { await DispatchAsync(token); }
            catch (DbUpdateConcurrencyException) { }
            catch (OperationCanceledException) when (token.IsCancellationRequested) { break; }
            catch (Exception exception)
            {
                logger.LogWarning(exception, "Dispatch cycle failed; queued jobs remain durable");
                await Task.Delay(TimeSpan.FromSeconds(1), token);
            }
            await Task.Delay(interval, token);
        }
    }

    private async Task DispatchAsync(CancellationToken token)
    {
        var now = DateTimeOffset.UtcNow;
        await using var db = await factory.CreateDbContextAsync(token);
        var expired = await db.Jobs.Where(job => job.State == JobState.Running && job.LeaseUntil <= now)
            .OrderBy(job => job.LeaseUntil).Take(64).ToListAsync(token);
        foreach (var job in expired)
            RetryPolicy.Fail(job, now, "Worker lease expired.");

        var due = await db.Jobs.Where(job => (job.State == JobState.Pending || job.State == JobState.Retrying)
                && job.DueAt <= now)
            .OrderByDescending(job => job.Priority).ThenBy(job => job.DueAt).Take(128).ToListAsync(token);
        foreach (var job in due)
        {
            job.Move(JobState.Queued, now, "Ready for delivery.");
            job.PublishAt = now;
        }
        await db.SaveChangesAsync(token);
        foreach (var job in expired)
        {
            ForgeTelemetry.RecordOutcome(job, now);
            logger.LogWarning("Recovered expired lease for {JobId} attempt {Attempt}: {State}",
                job.Id, job.Attempts, job.State);
        }

        // Fetch only the values needed to publish. A recent cancellation or claim makes a message harmless.
        var deliveries = await db.Jobs.AsNoTracking()
            .Where(job => job.State == JobState.Queued && job.PublishAt <= now)
            .OrderByDescending(job => job.Priority).ThenBy(job => job.PublishAt).Take(128)
            .Select(job => new { job.Id, job.Priority, job.Delivery }).ToListAsync(token);
        await Task.WhenAll(deliveries.Select(item => queue.PublishAsync(item.Priority, item.Id, item.Delivery)));
        if (deliveries.Count == 0) return;
        var epochs = deliveries.Select(item => item.Delivery).ToArray();
        var republishAt = DateTimeOffset.UtcNow.AddSeconds(options.RepublishSeconds);
        await db.Jobs.Where(job => job.State == JobState.Queued && epochs.Contains(job.Delivery))
            .ExecuteUpdateAsync(update => update.SetProperty(job => job.PublishAt, republishAt), token);
    }
}

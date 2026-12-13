using Microsoft.EntityFrameworkCore;
using StackExchange.Redis;

namespace TaskForge;

public sealed class Worker(IDbContextFactory<ForgeDb> factory, StreamQueue queue, ForgeOptions options,
    ILogger<Worker> logger) : BackgroundService
{
    private readonly string _id = $"{Environment.MachineName}-{Guid.NewGuid():N}";
    private int _active;

    protected override async Task ExecuteAsync(CancellationToken token)
    {
        logger.LogInformation("Worker {Worker} started with {Concurrency} slots", _id, options.Concurrency);
        var slots = Enumerable.Range(0, options.Concurrency).Select(slot => ConsumeAsync(slot, token));
        try { await Task.WhenAll(slots.Append(HeartbeatAsync(token))); }
        catch (OperationCanceledException) when (token.IsCancellationRequested) { }
        finally
        {
            using var cleanup = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            try { await WriteHeartbeatAsync(true, cleanup.Token); }
            catch (Exception exception) { logger.LogWarning(exception, "Final heartbeat failed for {Worker}", _id); }
        }
    }

    private async Task ConsumeAsync(int slot, CancellationToken token)
    {
        var consumer = $"{_id}-{slot}";
        var cursors = StreamQueue.Order.ToDictionary(priority => priority, _ => (RedisValue)"0-0");
        var nextReclaim = DateTimeOffset.MinValue;
        while (!token.IsCancellationRequested)
        {
            try
            {
                var received = false;
                var reclaim = DateTimeOffset.UtcNow >= nextReclaim;
                if (reclaim) nextReclaim = DateTimeOffset.UtcNow.AddSeconds(1);
                foreach (var priority in StreamQueue.Order)
                {
                    token.ThrowIfCancellationRequested();
                    if (reclaim)
                    {
                        var pending = await queue.ReclaimAsync(priority, consumer, cursors[priority]);
                        cursors[priority] = pending.NextStartId;
                        foreach (var entry in pending.ClaimedEntries)
                            await HandleAsync(priority, entry, token);
                    }
                    var entries = await queue.ReadAsync(priority, consumer);
                    if (entries.Length == 0) continue;
                    received = true;
                    await HandleAsync(priority, entries[0], token);
                    break;
                }
                if (!received) await Task.Delay(options.PollMilliseconds, token);
            }
            catch (OperationCanceledException) when (token.IsCancellationRequested) { break; }
            catch (Exception exception)
            {
                logger.LogWarning(exception, "Delivery loop failed for {Consumer}", consumer);
                try { await queue.EnsureAsync(); }
                catch (RedisException) { }
                await Task.Delay(TimeSpan.FromSeconds(1), token);
            }
        }
    }

    private async Task HandleAsync(Priority priority, StreamEntry entry, CancellationToken token)
    {
        var jobId = entry.Values.FirstOrDefault(item => item.Name == "job").Value;
        var delivery = entry.Values.FirstOrDefault(item => item.Name == "delivery").Value;
        if (Guid.TryParse(jobId.ToString(), out var id) && Guid.TryParse(delivery.ToString(), out var epoch))
        {
            var job = await ClaimAsync(id, epoch, token);
            if (job is not null)
            {
                Interlocked.Increment(ref _active);
                try { await ExecuteAttemptAsync(job, token); }
                finally { Interlocked.Decrement(ref _active); }
            }
        }
        await queue.AcknowledgeAsync(priority, entry.Id, delivery);
    }

    private async Task<Job?> ClaimAsync(Guid id, Guid delivery, CancellationToken token)
    {
        await using var db = await factory.CreateDbContextAsync(token);
        var job = await db.Jobs.SingleOrDefaultAsync(item => item.Id == id, token);
        if (job is null || job.State != JobState.Queued || job.Delivery != delivery) return null;

        var now = DateTimeOffset.UtcNow;
        job.Move(JobState.Running, now, "Execution started.", _id);
        job.LeaseUntil = now.AddSeconds(options.LeaseSeconds);
        try { await db.SaveChangesAsync(token); }
        catch (DbUpdateConcurrencyException) { return null; }
        ForgeTelemetry.QueueWait.Record((now - job.QueuedAt!.Value).TotalMilliseconds);
        return job;
    }

    private async Task ExecuteAttemptAsync(Job job, CancellationToken stopping)
    {
        using var span = ForgeTelemetry.Traces.StartActivity("job.execute");
        span?.SetTag("job.id", job.Id);
        span?.SetTag("job.type", job.Type);
        span?.SetTag("job.attempt", job.Attempts);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(job.TimeoutSeconds));
        using var execution = CancellationTokenSource.CreateLinkedTokenSource(stopping, timeout.Token);
        using var stopRenewal = new CancellationTokenSource();
        var renewal = RenewAsync(job, execution, stopRenewal.Token);
        string? result = null;
        string? error = null;
        var permanent = false;
        try
        {
            logger.LogInformation("Executing {JobType} job {JobId}, attempt {Attempt}", job.Type, job.Id, job.Attempts);
            result = await Task.Run(() => JobHandlers.Run(job.Type, job.Payload, execution.Token), execution.Token);
        }
        catch (OperationCanceledException) when (execution.IsCancellationRequested)
        {
            error = stopping.IsCancellationRequested ? "Worker shut down." :
                timeout.IsCancellationRequested ? "Execution timed out." : "Execution interrupted.";
        }
        catch (JobInputException exception)
        {
            error = exception.Message;
            permanent = true;
        }
        catch (Exception exception)
        {
            logger.LogError(exception, "Handler failed for {JobId} on attempt {Attempt}", job.Id, job.Attempts);
            error = "Handler failed. See worker logs.";
        }
        finally
        {
            await stopRenewal.CancelAsync();
            await renewal;
        }

        using var finish = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        await FinishAsync(job, result, error, permanent, finish.Token);
    }

    private async Task RenewAsync(Job claimed, CancellationTokenSource execution, CancellationToken stop)
    {
        try
        {
            while (true)
            {
                await Task.Delay(TimeSpan.FromSeconds(1), stop);
                await using var db = await factory.CreateDbContextAsync(stop);
                var now = DateTimeOffset.UtcNow;
                var updated = await Owned(db, claimed, now).Where(job => !job.CancelRequested)
                    .ExecuteUpdateAsync(update => update.SetProperty(job => job.LeaseUntil, now.AddSeconds(options.LeaseSeconds))
                        .SetProperty(job => job.Version, Guid.NewGuid()), stop);
                if (updated != 0) continue;
                await execution.CancelAsync();
                return;
            }
        }
        catch (OperationCanceledException) when (stop.IsCancellationRequested) { }
        catch (Exception exception)
        {
            logger.LogWarning(exception, "Lease renewal failed for {JobId}", claimed.Id);
            await execution.CancelAsync();
        }
    }

    private async Task FinishAsync(Job claimed, string? result, string? error, bool permanent, CancellationToken token)
    {
        while (true)
        {
            var now = DateTimeOffset.UtcNow;
            await using var db = await factory.CreateDbContextAsync(token);
            var job = await Owned(db, claimed, now).SingleOrDefaultAsync(token);
            if (job is null) return;
            if (job.CancelRequested || error is not null)
                RetryPolicy.Fail(job, now, error ?? "Execution cancelled.", permanent);
            else
            {
                job.Result = result;
                job.Error = null;
                job.Move(JobState.Completed, now, "Execution completed.");
            }
            try { await db.SaveChangesAsync(token); }
            catch (DbUpdateConcurrencyException) { continue; }
            ForgeTelemetry.RecordOutcome(job, now);
            logger.LogInformation("Job {JobId} attempt {Attempt} finished as {State}", job.Id, job.Attempts, job.State);
            return;
        }
    }

    private IQueryable<Job> Owned(ForgeDb db, Job claimed, DateTimeOffset now) =>
        db.Jobs.Where(job => job.Id == claimed.Id && job.Delivery == claimed.Delivery &&
            job.Attempts == claimed.Attempts && job.State == JobState.Running &&
            job.WorkerId == _id && job.LeaseUntil > now);

    private async Task HeartbeatAsync(CancellationToken token)
    {
        while (!token.IsCancellationRequested)
        {
            try { await WriteHeartbeatAsync(false, token); }
            catch (OperationCanceledException) when (token.IsCancellationRequested) { break; }
            catch (Exception exception) { logger.LogWarning(exception, "Heartbeat failed for {Worker}", _id); }
            await Task.Delay(TimeSpan.FromSeconds(2), token);
        }
    }

    private async Task WriteHeartbeatAsync(bool stopped, CancellationToken token)
    {
        await using var db = await factory.CreateDbContextAsync(token);
        var now = DateTimeOffset.UtcNow;
        var active = Volatile.Read(ref _active);
        await db.Database.ExecuteSqlInterpolatedAsync($"""
            INSERT INTO "Workers" ("Id", "Concurrency", "Active", "SeenAt", "Stopped")
            VALUES ({_id}, {options.Concurrency}, {active}, {now}, {stopped})
            ON CONFLICT ("Id") DO UPDATE
            SET "Active" = EXCLUDED."Active", "SeenAt" = EXCLUDED."SeenAt", "Stopped" = EXCLUDED."Stopped"
            """, token);
        ForgeTelemetry.Utilization.Record((double)active / options.Concurrency);
    }
}

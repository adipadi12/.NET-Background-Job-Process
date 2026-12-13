using Microsoft.EntityFrameworkCore;

namespace TaskForge;

public enum JobState { Pending, Queued, Running, Completed, Failed, Retrying, Cancelled, DeadLettered }
public enum Priority { Low, Normal, High }

public sealed class Job
{
    public Guid Id { get; init; } = Guid.NewGuid();
    public required string Type { get; init; }
    public required string Payload { get; init; }
    public string? IdempotencyKey { get; init; }
    public required string Fingerprint { get; init; }
    public Priority Priority { get; init; }
    public JobState State { get; private set; }
    public Guid Version { get; private set; } = Guid.NewGuid();
    public Guid Delivery { get; private set; }
    public DateTimeOffset CreatedAt { get; init; }
    public DateTimeOffset DueAt { get; set; }
    public DateTimeOffset? PublishAt { get; set; }
    public DateTimeOffset? QueuedAt { get; private set; }
    public DateTimeOffset? StartedAt { get; private set; }
    public DateTimeOffset? FinishedAt { get; private set; }
    public DateTimeOffset? LeaseUntil { get; set; }
    public string? WorkerId { get; private set; }
    public int Attempts { get; private set; }
    public int CycleAttempts { get; private set; }
    public int MaxAttempts { get; init; }
    public int TimeoutSeconds { get; init; }
    public bool CancelRequested { get; private set; }
    public string? Result { get; set; }
    public string? Error { get; set; }
    public List<JobEvent> Events { get; } = [];

    public bool Terminal => State is JobState.Completed or JobState.Failed or JobState.Cancelled or JobState.DeadLettered;

    public void Move(JobState next, DateTimeOffset now, string message, string? worker = null)
    {
        var legal = (State, next) switch
        {
            (JobState.Pending or JobState.Retrying, JobState.Queued or JobState.Cancelled) => true,
            (JobState.Queued, JobState.Running or JobState.Cancelled) => true,
            (JobState.Running, JobState.Completed or JobState.Failed or JobState.Retrying
                or JobState.Cancelled or JobState.DeadLettered) => true,
            (JobState.Failed or JobState.DeadLettered, JobState.Retrying) => true,
            _ => false
        };
        if (!legal) throw new InvalidOperationException($"Cannot move {State} to {next}.");

        var previous = State;
        State = next;
        Version = Guid.NewGuid();
        if (next == JobState.Queued)
        {
            QueuedAt = now;
            Delivery = Guid.NewGuid();
        }
        if (next == JobState.Running)
        {
            WorkerId = worker;
            StartedAt = now;
            Attempts++;
            CycleAttempts++;
        }
        Log(now, message,
            previous == JobState.Running ? (now - StartedAt!.Value).TotalMilliseconds : null,
            next == JobState.Running ? (now - QueuedAt!.Value).TotalMilliseconds : null);
        if (next != JobState.Running)
        {
            LeaseUntil = null;
            WorkerId = null;
        }
        if (previous is JobState.Failed or JobState.DeadLettered)
        {
            CycleAttempts = 0;
            Error = null;
        }
        FinishedAt = Terminal ? now : null;
    }

    public void Cancel(DateTimeOffset now)
    {
        if (State != JobState.Running)
        {
            Move(JobState.Cancelled, now, "Cancelled before execution.");
        }
        else if (!CancelRequested)
        {
            CancelRequested = true;
            Version = Guid.NewGuid();
            Log(now, "Cancellation requested.");
        }
    }

    public void Log(DateTimeOffset now, string message, double? durationMs = null, double? queueMs = null)
        => Events.Add(new JobEvent
        {
            JobId = Id, At = now, State = State, Attempt = Attempts, Message = message,
            DurationMs = durationMs, QueueMs = queueMs
        });
}

public sealed class JobEvent
{
    public long Id { get; init; }
    public Guid JobId { get; init; }
    public DateTimeOffset At { get; init; }
    public JobState State { get; init; }
    public int Attempt { get; init; }
    public required string Message { get; init; }
    public double? DurationMs { get; init; }
    public double? QueueMs { get; init; }
}

public sealed class WorkerRecord
{
    public required string Id { get; init; }
    public int Concurrency { get; init; }
    public int Active { get; set; }
    public DateTimeOffset SeenAt { get; set; }
    public bool Stopped { get; set; }
}

public sealed class ForgeDb(DbContextOptions<ForgeDb> options) : DbContext(options)
{
    public DbSet<Job> Jobs => Set<Job>();
    public DbSet<JobEvent> JobEvents => Set<JobEvent>();
    public DbSet<WorkerRecord> Workers => Set<WorkerRecord>();

    protected override void OnModelCreating(ModelBuilder model)
    {
        var jobs = model.Entity<Job>();
        jobs.Property(job => job.Version).IsConcurrencyToken();
        jobs.HasIndex(job => job.IdempotencyKey).IsUnique();
        jobs.HasIndex(job => new { job.State, job.DueAt });
        jobs.HasIndex(job => new { job.State, job.PublishAt });
        jobs.HasIndex(job => new { job.State, job.LeaseUntil });
        jobs.HasIndex(job => new { job.CreatedAt, job.Id });
        jobs.HasIndex(job => job.FinishedAt);
        jobs.HasMany(job => job.Events).WithOne().HasForeignKey(item => item.JobId);
        var events = model.Entity<JobEvent>();
        events.HasIndex(item => new { item.JobId, item.Id });
        events.HasIndex(item => new { item.At, item.Id });
    }
}

public sealed class ForgeOptions
{
    public int Concurrency { get; init; } = 2;
    public int LeaseSeconds { get; init; } = 15;
    public int RepublishSeconds { get; init; } = 60;
    public int PollMilliseconds { get; init; } = 100;
    public string StreamPrefix { get; init; } = "taskforge";
}

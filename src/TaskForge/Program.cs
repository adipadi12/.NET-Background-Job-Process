using System.Security.Claims;
using System.Security.Cryptography;
using System.Text;
using System.Text.Encodings.Web;
using System.Text.Json.Serialization;
using Microsoft.AspNetCore.Authentication;
using Microsoft.EntityFrameworkCore;
using Microsoft.OpenApi;
using Microsoft.Extensions.Options;
using OpenTelemetry.Metrics;
using OpenTelemetry.Resources;
using OpenTelemetry.Trace;
using StackExchange.Redis;
using TaskForge;

var builder = WebApplication.CreateBuilder(args);
var role = builder.Configuration["Forge:Role"] ?? "api";
if (role is not ("api" or "worker"))
    throw new InvalidOperationException("Forge:Role must be api or worker.");
var options = builder.Configuration.GetSection("Forge").Get<ForgeOptions>() ?? new ForgeOptions();
if (options.Concurrency is < 1 or > 64 || options.LeaseSeconds < 3 || options.PollMilliseconds < 10 ||
    options.RepublishSeconds < 1 || string.IsNullOrWhiteSpace(options.StreamPrefix))
    throw new InvalidOperationException("Invalid job processing configuration.");
builder.WebHost.ConfigureKestrel(server => server.Limits.MaxRequestBodySize = 512 * 1024);
builder.Logging.AddFilter("Microsoft.AspNetCore.Hosting.Diagnostics", LogLevel.Warning);
builder.Services.AddSingleton(options);
builder.Services.AddDbContextFactory<ForgeDb>(db => db.UseNpgsql(
    builder.Configuration.GetConnectionString("Postgres") ?? throw new InvalidOperationException("Configure Postgres.")));
builder.Services.AddSingleton<IConnectionMultiplexer>(_ =>
{
    var redis = ConfigurationOptions.Parse(builder.Configuration.GetConnectionString("Redis") ?? "localhost:6379");
    redis.AbortOnConnectFail = false;
    return ConnectionMultiplexer.Connect(redis);
});
builder.Services.AddSingleton<StreamQueue>();
builder.Services.Configure<HostOptions>(host => host.ShutdownTimeout = TimeSpan.FromSeconds(20));
var telemetry = builder.Services.AddOpenTelemetry()
    .ConfigureResource(resource => resource.AddService($"taskforge-{role}"));
telemetry.WithMetrics(metrics =>
{
    metrics.AddMeter(ForgeTelemetry.Name);
    if (!string.IsNullOrWhiteSpace(builder.Configuration["OTEL_EXPORTER_OTLP_ENDPOINT"])) metrics.AddOtlpExporter();
});
telemetry.WithTracing(traces =>
{
    traces.AddSource(ForgeTelemetry.Name).AddAspNetCoreInstrumentation(options =>
        options.Filter = context => !context.Request.Path.StartsWithSegments("/hubs"));
    if (!string.IsNullOrWhiteSpace(builder.Configuration["OTEL_EXPORTER_OTLP_ENDPOINT"])) traces.AddOtlpExporter();
});

if (role == "worker")
{
    builder.Services.AddHostedService<Worker>();
}
else
{
    var reader = builder.Configuration["Auth:ReaderToken"];
    var oper = builder.Configuration["Auth:OperatorToken"];
    if (string.IsNullOrWhiteSpace(reader) || string.IsNullOrWhiteSpace(oper) || reader.Length < 16 ||
        oper.Length < 16 || reader == oper)
        throw new InvalidOperationException("Configure two distinct Reader and Operator tokens of at least 16 characters.");
    builder.Services.AddAuthentication("Bearer")
        .AddScheme<AuthenticationSchemeOptions, TokenAuthentication>("Bearer", null);
    builder.Services.AddAuthorization(auth => auth.AddPolicy("operator", policy => policy.RequireRole("operator")));
    builder.Services.AddProblemDetails();
    builder.Services.ConfigureHttpJsonOptions(json =>
        json.SerializerOptions.Converters.Add(new JsonStringEnumConverter(allowIntegerValues: false)));
    builder.Services.AddSignalR().AddJsonProtocol(json =>
        json.PayloadSerializerOptions.Converters.Add(new JsonStringEnumConverter(allowIntegerValues: false)));
    builder.Services.AddOpenApi(document =>
    {
        document.AddDocumentTransformer((api, _, _) =>
        {
            api.Info.Title = "TaskForge API";
            api.Info.Version = "1.0";
            api.Components ??= new OpenApiComponents();
            api.Components.SecuritySchemes = new Dictionary<string, IOpenApiSecurityScheme>
            {
                ["Bearer"] = new OpenApiSecurityScheme { Type = SecuritySchemeType.Http, Scheme = "bearer" }
            };
            api.Security = [new OpenApiSecurityRequirement { [new OpenApiSecuritySchemeReference("Bearer", api)] = [] }];
            return Task.CompletedTask;
        });
    });
    builder.Services.AddHostedService<Dispatcher>();
    builder.Services.AddHostedService<MonitorUpdates>();
}

var app = builder.Build();
if (role == "api")
{
    await using var db = await app.Services.GetRequiredService<IDbContextFactory<ForgeDb>>().CreateDbContextAsync();
    await db.Database.OpenConnectionAsync();
    // One migrator at a time. The session lock is released when the connection closes.
    await db.Database.ExecuteSqlRawAsync("SELECT pg_advisory_lock(4021705)");
    try { await db.Database.MigrateAsync(); }
    finally
    {
        await db.Database.ExecuteSqlRawAsync("SELECT pg_advisory_unlock(4021705)");
        await db.Database.CloseConnectionAsync();
    }

    app.UseExceptionHandler();
    app.UseStatusCodePages();
    app.UseAuthentication();
    app.UseAuthorization();
    app.MapOpenApi().RequireAuthorization();
    app.MapForgeApi();
}
app.MapGet("/health", async (IDbContextFactory<ForgeDb> factory, CancellationToken token) =>
{
    await using var healthDb = await factory.CreateDbContextAsync(token);
    return await healthDb.Database.CanConnectAsync(token) ? Results.Ok(new { status = "healthy" }) : Results.StatusCode(503);
}).ExcludeFromDescription();

await app.RunAsync();

public sealed class TokenAuthentication(IOptionsMonitor<AuthenticationSchemeOptions> options,
    ILoggerFactory logger, UrlEncoder encoder, IConfiguration configuration)
    : AuthenticationHandler<AuthenticationSchemeOptions>(options, logger, encoder)
{
    protected override Task<AuthenticateResult> HandleAuthenticateAsync()
    {
        var header = Request.Headers.Authorization.ToString();
        var token = header.StartsWith("Bearer ", StringComparison.OrdinalIgnoreCase) ? header[7..] : null;
        if (token is null && Request.Path == "/hubs/monitor")
            token = Request.Query["access_token"].FirstOrDefault();
        if (string.IsNullOrEmpty(token)) return Task.FromResult(AuthenticateResult.NoResult());

        var role = Matches(token, configuration["Auth:OperatorToken"]!) ? "operator" :
            Matches(token, configuration["Auth:ReaderToken"]!) ? "reader" : null;
        if (role is null) return Task.FromResult(AuthenticateResult.Fail("Invalid bearer token."));
        var identity = new ClaimsIdentity([new Claim(ClaimTypes.Name, role), new Claim(ClaimTypes.Role, role)], Scheme.Name);
        return Task.FromResult(AuthenticateResult.Success(new AuthenticationTicket(new ClaimsPrincipal(identity), Scheme.Name)));
    }

    private static bool Matches(string left, string right) =>
        CryptographicOperations.FixedTimeEquals(SHA256.HashData(Encoding.UTF8.GetBytes(left)),
            SHA256.HashData(Encoding.UTF8.GetBytes(right)));
}

public partial class Program;

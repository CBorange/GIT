using GIT_Backend.Application.Service;
using GIT_Backend.Controllers;
using GIT_Backend.Infra;
using GIT_Backend.Infra.Database;
using GIT_Backend.Infra.Middleware;
using GIT_Backend.Worker;
using Microsoft.AspNetCore.Mvc.ApplicationParts;
using Microsoft.EntityFrameworkCore;
using Serilog;
using StackExchange.Redis;

// Bootstrap log
Log.Logger = new LoggerConfiguration()
    .WriteTo.Console()
    .CreateBootstrapLogger();

try
{
    Log.Information("======== Starting GIT Backend Application! ========");
    var builder = WebApplication.CreateBuilder(args);

    // Real Log(Apply Serilog Provider)
    builder.Host.UseSerilog((context, services, loggerConfiguration) =>
        loggerConfiguration
            .ReadFrom.Configuration(context.Configuration)
            .ReadFrom.Services(services));

    // Environments load
    var envLoader = new EnvironmentLoader();
    var connectionString = envLoader.LoadMainDBConnectionString();
    var redisConnectionString = envLoader.LoadRedisConnectionString();
    var internalApiKey = envLoader.LoadInternalApiKey();

    builder.Services.AddDbContext<GITDBContext>(options =>
        options.UseNpgsql(connectionString).UseSnakeCaseNamingConvention());

    #region Add Services
    // Application
    builder.Services.AddScoped<CrawlerService>();
    builder.Services.AddScoped<AnalyzerService>();

    // Infrastructure
    builder.Services.AddSingleton<IConnectionMultiplexer>(_ =>
        ConnectionMultiplexer.Connect(redisConnectionString));

    // Background Workers
    builder.Services.AddHostedService<CrawlContentsConsumer>();
    builder.Services.AddHostedService<AnalyzeJobDispatcher>();
    builder.Services.AddHostedService<AnalyzedContentsConsumer>();

    // ASP.NET Core
    builder.Services.AddControllers();
    builder.Services.AddProblemDetails();
    builder.Services.AddExceptionHandler<GlobalExceptionHandler>();
    builder.Services.AddOpenApi();
    #endregion

    var app = builder.Build();

    // API Middleware Logging Scope
    var apiScopeLogger = app.Services
        .GetRequiredService<ILoggerFactory>()
        .CreateLogger("ApiExecutionScope");

    app.Use(async (context, next) =>
    {
        using var scope = LoggingScopeHelper.BeginApiScope(apiScopeLogger);
        await next(context);
    });
    app.UseSerilogRequestLogging();
    // build 직후에 scope 설정을 추가하여 인증, Middleware, ExceptionHandler 등 모든 요청 처리 과정에서 API 로그 scope가 유지되도록 함


    // Configure the HTTP request pipeline.

    if (app.Environment.IsDevelopment())
    {
        app.MapOpenApi();
    }
    if (!app.Environment.IsDevelopment())
    {
        app.UseHttpsRedirection();
    }

    app.UseAuthorization();
    app.UseWhen(
        context =>
            context.Request.Path.StartsWithSegments("/api/crawler", StringComparison.OrdinalIgnoreCase) ||
            context.Request.Path.StartsWithSegments("/api/analyzer", StringComparison.OrdinalIgnoreCase),
        internalApiApp =>
        {
            internalApiApp.UseMiddleware<InternalApiAuthorizationMiddleware>(internalApiKey);
        });

    app.UseExceptionHandler();
    app.MapControllers();

    app.Run();
}
catch (Exception ex) when (ex is HostAbortedException || ex.GetType().Name == "StopTheHostException")
{
    // EF Core design-time tooling host abort
}
catch (Exception ex)
{
    Log.Fatal(ex, "GIT Backend Application terminated unexpectedly.");
    Environment.ExitCode = 1;
}
finally
{
    Log.CloseAndFlush();
}


using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;

internal class OutboxPublisherWorker : BackgroundService
{
    private readonly ILogger<OutboxPublisherWorker> _logger;
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly string _workerId = $"{Environment.MachineName}-{Guid.NewGuid()}";
    public OutboxPublisherWorker(ILogger<OutboxPublisherWorker> logger, Microsoft.Extensions.DependencyInjection.IServiceScopeFactory scopeFactory)
    {
        _logger = logger;
        _scopeFactory = scopeFactory;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _logger.LogInformation("Outbox worker started with {WorkerId}.",_workerId);
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await ProcessBatchAsync(stoppingToken);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error occurred executing outbox worker {WorkerId}.", _workerId);
            }
            await Task.Delay(TimeSpan.FromSeconds(5), stoppingToken);
        }
    }

    private async Task ProcessBatchAsync(CancellationToken stoppingToken)
    {
        using var scope=_scopeFactory.CreateScope();
        var db= scope.ServiceProvider.GetRequiredService<OutboxDemo.Data.AppDbContext>();
        var now=DateTime.UtcNow;
        var lockUntil = now.AddSeconds(30);
        var messages = await db.OutboxMessages
            .Where(x => x.ProcessedOnUtc == null && (x.LockedUntilUtc == null || x.LockedUntilUtc < now))
            .OrderBy(x => x.OccurredOnUtc)
            .Take(10)
            .ToListAsync(stoppingToken);
        await db.SaveChangesAsync(stoppingToken); // Save locks
        if (!messages.Any())
        {
            return;
        }
        foreach (var message in messages)
        {
            // Lock the message
            message.LockedUntilUtc = lockUntil;
            message.LockedBy = _workerId;
        }
        foreach (var m in messages)
        {
            try
            {
                _logger.LogInformation("PUBLISH ✅ Outbox {Id} Type={Type} Payload={Payload}",
                    m.Id, m.Type, m.Payload);
                m.ProcessedOnUtc = DateTime.UtcNow;
                m.LastError = null;
            }
            catch (Exception ex)
            {
                m.AttemptCount += 1;
                m.LastError = ex.Message;
                m.LockedUntilUtc = DateTime.UtcNow.AddSeconds(Math.Min(60, 2 * m.AttemptCount));

                _logger.LogWarning(ex, "PUBLISH ❌ Outbox {Id} Attempt={Attempt}", m.Id, m.AttemptCount);
            }
        }

        await db.SaveChangesAsync(stoppingToken);
    }
}
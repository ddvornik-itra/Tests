using Microsoft.Data.SqlClient;
using NLog.Extensions.Logging;
using NServiceBus.Extensions.Logging;
using NServiceBus.Logging;
using NServiceBus.Persistence.Sql;
using System.Data;

[assembly: SqlPersistenceSettings(MsSqlServerScripts = true)]

namespace Tests;

internal static class Program
{
    const string sqlConnectionString = "Server=localhost,1433;Database=OutboxCleanerRepro;User Id=sa;Password=Outbox123!;Encrypt=True;TrustServerCertificate=True";
    
    const string rabbitConnectionString = "host=localhost;username=outbox;password=Outbox123!;port=5672;virtualhost=/";

    const int iterations = 500;

    public static async Task Main(string[] args)
    {
        AppContext.SetSwitch("NServiceBus.Core.Hosting.UseV2DeterministicGuid", true); //to prevent warnings

        CleanupOldLogs();
        await CreateDatabaseIfNeeded();

        ConfigureLogger();
        var log = LogManager.GetLogger(typeof(Program));

        EndpointConfiguration Configure(bool seed)
        {
            var configuration = new EndpointConfiguration("OutboxCleanerRepro");
            configuration.UseSerialization<SystemJsonSerializer>();
            configuration.SendFailedMessagesTo("OutboxCleanerRepro.error");
            var transport = configuration.UseTransport(new RabbitMQTransport(RoutingTopology.Conventional(QueueType.Classic), rabbitConnectionString));
            var persistence = configuration.UsePersistence<SqlPersistence>();
            persistence.SqlDialect<SqlDialect.MsSqlServer>();
            persistence.ConnectionBuilder(() => new SqlConnection(sqlConnectionString));
            var outbox = configuration.EnableOutbox();
            outbox.RunDeduplicationDataCleanupEvery(TimeSpan.FromMilliseconds(100)); // to trigger the issue quickly
            if (seed)
            {
                outbox.DisableCleanup();
                configuration.EnableInstallers();
            }
            return configuration;
        }

        await SendSeedMessage(log);

        await Task.Delay(TimeSpan.FromSeconds(2));

        for (var i = 1; i <= iterations; i++)
        {
            await StartStopEndpoint(iterations, log, i);
        }
        log.Info("Finished. Inspect nsb_log_*.txt for cleaner SQL cancellation errors");

        async Task SendSeedMessage(ILog log)
        {
            var endpoint = await Endpoint.Start(Configure(seed: true));
            try
            {
                var id = Guid.NewGuid().ToString();
                var options = new SendOptions();
                options.RouteToThisEndpoint();
                options.SetMessageId(id);
                await endpoint.Send(new SeedMessage(), options);

                await VerifyMessageDispatched(log, id);
            }
            finally
            {
                await endpoint.Stop();
            }
        }

        async Task StartStopEndpoint(int iterations, ILog log, int i)
        {
            var endpoint = await Endpoint.Start(Configure(seed: false));
            try
            {
                await Task.Delay(Random.Shared.Next(50, 151));
            }
            finally
            {
                log.Info($"Cycle {i}/{iterations}: STOP requested.");
                await endpoint.Stop();
                log.Info($"Cycle {i}/{iterations}: STOP completed.");
            }
        }
    }

    private static async Task VerifyMessageDispatched(ILog log, string id)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        await using var connection = new SqlConnection(sqlConnectionString);
        await connection.OpenAsync(timeout.Token);
        await using var command = connection.CreateCommand();
        command.CommandText = "SELECT COUNT(*) FROM [dbo].[OutboxCleanerRepro_OutboxData] WHERE MessageId = @Id AND Dispatched = 1";
        command.Parameters.Add("@Id", SqlDbType.NVarChar, 200).Value = id;
        while ((int)(await command.ExecuteScalarAsync(timeout.Token))! != 1)
        {
            await Task.Delay(10, timeout.Token);
        }
        log.Info($"Seed {id} verified as dispatched.");
    }

    private static void ConfigureLogger()
    {
        var nlog = new NLog.LogFactory();
        nlog.ThrowExceptions = true;
        nlog.Configuration = new NLog.Config.XmlLoggingConfiguration(Path.Combine(AppContext.BaseDirectory, "NLog.config"), nlog);
        var loggerFactory = new NLogLoggerFactory(new NLogProviderOptions(), nlog);
        LogManager.UseFactory(new ExtensionsLoggerFactory(loggerFactory));
    }

    private static async Task CreateDatabaseIfNeeded()
    {
        var database = new SqlConnectionStringBuilder(sqlConnectionString);
        var databaseName = database.InitialCatalog;
        database.InitialCatalog = "master";
        await using (var connection = new SqlConnection(database.ConnectionString))
        {
            await connection.OpenAsync();
            await using var command = connection.CreateCommand();
            command.CommandText = """
                IF DB_ID(@Name) IS NULL
                BEGIN
                    DECLARE @Sql nvarchar(max) = N'CREATE DATABASE ' + QUOTENAME(@Name);
                    EXEC(@Sql);
                END
                """;
            command.Parameters.Add("@Name", SqlDbType.NVarChar, 128).Value = databaseName;
            await command.ExecuteNonQueryAsync();
        }
    }

    private static void CleanupOldLogs()
    {
        foreach (var pattern in new[] { "nsb_log_*.txt", "license_log_*.txt" })
        {
            foreach (var file in Directory.EnumerateFiles(AppContext.BaseDirectory, pattern))
            {
                File.Delete(file);
            }
        }
    }
}

public sealed class SeedMessage : ICommand;
public sealed class DispatchedProbe : IMessage;

public sealed class SeedHandler : IHandleMessages<SeedMessage>
{
    public Task Handle(SeedMessage message, IMessageHandlerContext context) =>
        context.SendLocal(new DispatchedProbe());
}

public sealed class ProbeHandler : IHandleMessages<DispatchedProbe>
{
    public Task Handle(DispatchedProbe message, IMessageHandlerContext context) => Task.CompletedTask;
}

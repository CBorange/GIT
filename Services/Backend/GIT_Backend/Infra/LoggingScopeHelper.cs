using Microsoft.Extensions.Logging;

namespace GIT_Backend.Infra
{
    public static class LoggingScopeHelper
    {
        public const string ExecutionTypeProperty = "ExecutionType";
        public const string WorkerNameProperty = "WorkerName";

        public const string ApiExecutionType = "Api";
        public const string WorkerExecutionType = "Worker";

        public static IDisposable? BeginApiScope(ILogger logger)
        {
            return logger.BeginScope(new Dictionary<string, object>
            {
                [ExecutionTypeProperty] = ApiExecutionType
            });
        }

        public static IDisposable? BeginWorkerScope(ILogger logger, string workerName)
        {
            return logger.BeginScope(new Dictionary<string, object>
            {
                [ExecutionTypeProperty] = WorkerExecutionType,
                [WorkerNameProperty] = workerName
            });
        }
    }
}

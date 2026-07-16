using GIT_Backend.Application.Common;
using Microsoft.AspNetCore.Diagnostics;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.WebUtilities;

namespace GIT_Backend.Controllers
{
    public sealed class GlobalExceptionHandler : IExceptionHandler
    {
        private readonly ILogger<GlobalExceptionHandler> _logger;

        public GlobalExceptionHandler(ILogger<GlobalExceptionHandler> logger)
        {
            _logger = logger;
        }

        public async ValueTask<bool> TryHandleAsync(HttpContext context, Exception exception, CancellationToken cancellationToken)
        {
            var statusCode = exception switch
            {
                BadRequestException => StatusCodes.Status400BadRequest,
                NotFoundException => StatusCodes.Status404NotFound,
                ConflictException => StatusCodes.Status409Conflict,
                UnauthorizedAccessException => StatusCodes.Status401Unauthorized,
                _ => StatusCodes.Status500InternalServerError
            };

            if (statusCode >= 500)
                _logger.LogError(exception, "Unhandled exception occurred. traceId={TraceId}", context.TraceIdentifier);
            else
                _logger.LogWarning(exception, "Handled exception occurred. traceId={TraceId}", context.TraceIdentifier);

            var problemDetails = new ProblemDetails
            {
                Status = statusCode,
                Title = ReasonPhrases.GetReasonPhrase(statusCode),
                Detail = GetDetail(exception, statusCode),
                Instance = context.Request.Path
            };

            problemDetails.Extensions["traceId"] = context.TraceIdentifier;

            context.Response.StatusCode = statusCode;
            context.Response.ContentType = "application/problem+json";

            await context.Response.WriteAsJsonAsync(problemDetails, cancellationToken);
            return true;
        }

        /// <summary>
        /// 추후 Exception별로 도메인적 의미를 담은 Title을 반환할 계획이면 이 메소드 수정해서 사용하고 단순 ReasonPhrase 반환하는 용도라면 사용하지 말것
        /// </summary>
        /// <param name="statusCode"></param>
        /// <returns></returns>
        [Obsolete("단순 StatusCode -> ReasonPhrase 변환 로직이므로 Depercated됨 ")]
        private static string GetTitle(int statusCode)
        {
            return statusCode switch
            {
                StatusCodes.Status400BadRequest => "Bad Request",
                StatusCodes.Status401Unauthorized => "Unauthorized",
                StatusCodes.Status404NotFound => "Not Found",
                StatusCodes.Status409Conflict => "Conflict",
                _ => "Internal Server Error"
            };
        }

        private static string GetDetail(Exception exception, int statusCode)
        {
            return statusCode == StatusCodes.Status500InternalServerError
                ? "Server error occurred."
                : exception.Message;
        }
    }
}

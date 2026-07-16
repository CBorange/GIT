namespace GIT_Backend.Application.Common
{
    public class AppException : Exception
    {
        public AppException(string message) : base(message) { }
        public virtual int StatusCode => StatusCodes.Status500InternalServerError;
    }

    /// <summary>
    /// 잘못된 요청(사용자 Payload 등), 요청자체가 실패
    /// </summary>
    public sealed class BadRequestException : AppException
    {
        public BadRequestException(string message) : base(message) { }
        public override int StatusCode => StatusCodes.Status400BadRequest;
    }

    /// <summary>
    /// 리소스 없음
    /// </summary>
    public sealed class NotFoundException : AppException
    {
        public NotFoundException(string resourceName, object key, string? additionalMsg = null)
            : base($"{resourceName} was not found. key={key}\nAdditional Message={additionalMsg ?? string.Empty}")
        {
            ResourceName = resourceName;
            Key = key;
            AdditionalMsg = additionalMsg;
        }

        public string ResourceName { get; }
        public object Key { get; }
        public string? AdditionalMsg { get; }

        public override int StatusCode => StatusCodes.Status404NotFound;
    }

    /// <summary>
    /// 요청 문법은 성공, 권한도 있음 근데 리소스 상태가 유효하지 않은 경우
    /// ex) 중복 리소스 생성, 정책상 불가(Status 충돌) 등
    /// </summary>
    public sealed class ConflictException : AppException
    {
        public ConflictException(string message) : base(message) { }
        public override int StatusCode => StatusCodes.Status409Conflict;
    }
}

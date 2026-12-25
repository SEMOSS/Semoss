"""Why a call failed, in plain words.

Operators read these messages. They should not have to know that a rejected key surfaces as
``ClientError`` or a missing profile as ``ProfileNotFound``. Nothing here repeats a message
from the failing library: those can carry request ids, account ids or parts of a credential.
"""

import ssl
from typing import Literal

import httpx

# AWS answers these when the credentials themselves are not accepted (wrong, expired, or from
# the other partition), as opposed to being accepted but not allowed to do one thing.
REJECTED_CODES = frozenset(
    {
        "AuthFailure",
        "InvalidClientTokenId",
        "InvalidAccessKeyId",
        "UnrecognizedClientException",
        "SignatureDoesNotMatch",
        "InvalidSignatureException",
        "IncompleteSignature",
        "MissingAuthenticationToken",
        "ExpiredToken",
        "ExpiredTokenException",
        "RequestExpired",
    }
)
DENIED_CODES = frozenset(
    {"AccessDenied", "AccessDeniedException", "UnauthorizedOperation", "UnauthorizedAccess"}
)
THROTTLED_CODES = frozenset(
    {"Throttling", "ThrottlingException", "TooManyRequestsException", "RequestLimitExceeded"}
)
# botocore's own errors for credentials that are missing or cannot be loaded
NO_CREDENTIALS = frozenset(
    {
        "NoCredentialsError",
        "PartialCredentialsError",
        "ProfileNotFound",
        "TokenRetrievalError",
        "CredentialRetrievalError",
        "UnauthorizedSSOTokenError",
        "SSOTokenLoadError",
    }
)
UNREACHABLE = frozenset(
    {
        "EndpointConnectionError",
        "ConnectTimeoutError",
        "ReadTimeoutError",
        "ConnectionClosedError",
        "ProxyConnectionError",
        "ConnectionError",
    }
)


def aws_code(exc: BaseException) -> str | None:
    """The error code AWS returned, if this is an AWS error response."""
    response = getattr(exc, "response", None)
    if not isinstance(response, dict):
        return None
    error = response.get("Error")
    code = error.get("Code") if isinstance(error, dict) else None
    return code if isinstance(code, str) and code else None


def credentials_unusable(exc: BaseException) -> bool:
    """True when the AWS credentials are missing, unreadable, or rejected by AWS."""
    return aws_code(exc) in REJECTED_CODES or type(exc).__name__ in NO_CREDENTIALS


def unreadable(exc: BaseException) -> bool:
    """True when a read failed in a way that says nothing about that one service: the
    credentials were refused, or AWS could not be reached at all. An answer from AWS that
    names a different problem (access denied, throttled, a bad parameter) is not this."""
    return credentials_unusable(exc) or aws_code(exc) is None


def plain_failure(exc: BaseException) -> str:
    code = aws_code(exc)
    name = type(exc).__name__
    if name == "ProfileNotFound":
        return "the AWS profile named in the environment was not found"
    if name in NO_CREDENTIALS and name != "TokenRetrievalError":
        return "no usable AWS credentials were found"
    if code in REJECTED_CODES or name == "TokenRetrievalError":
        return "AWS rejected the credentials (invalid, expired, or from the other partition)"
    if code in DENIED_CODES:
        return "the credentials are not allowed to make this call"
    if code in THROTTLED_CODES:
        return "AWS is limiting the number of calls"
    if name in UNREACHABLE:
        return "AWS could not be reached"
    if code is not None:
        return f"AWS answered {code}"
    if isinstance(exc, ssl.SSLCertVerificationError) or "CERTIFICATE_VERIFY_FAILED" in str(exc):
        return "the certificate is not trusted"
    if isinstance(exc, httpx.TimeoutException | TimeoutError):
        return "the connection timed out"
    if isinstance(exc, httpx.ConnectError | ConnectionError):
        return "the connection was refused or the host could not be reached"
    if isinstance(exc, FileNotFoundError):
        return "the file was not found"
    if isinstance(exc, PermissionError):
        return "the file cannot be read (permission denied)"
    return "the call failed"


def aws_step_state(
    exc: BaseException,
) -> Literal["refused", "unreachable", "denied", "failed"]:
    """How an AWS read ended, for the setup panel: ``refused`` (the credentials are missing or
    rejected), ``unreachable``, ``denied`` (accepted but not allowed this call) or ``failed``."""
    if credentials_unusable(exc):
        return "refused"
    if unreadable(exc):
        return "unreachable"
    if aws_code(exc) in DENIED_CODES:
        return "denied"
    return "failed"

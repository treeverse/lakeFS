import http
import json
import pickle
import socket

import pytest
import urllib3.exceptions
from lakefs_sdk import ApiException

import lakefs
from lakefs.client import Client
from lakefs.exceptions import api_exception_handler, LakeFSException, RequestTimeoutException, ServerException


class TestException(ApiException):
    __test__ = False  # Not a test case
    def __init__(self, status: int, reason: str, body: str):
        super().__init__()
        self.status = status
        self.reason = reason
        self.body = body

def test_http_error_list():
    expected_reason = "my reason"
    body = json.dumps(['foo', {'bar': ('baz', None, 1.0, 2)}])
    resp =  TestException(http.HTTPStatus.FORBIDDEN.value, expected_reason, body)
    try:
        with api_exception_handler():
            raise resp
    except ServerException as e:
        assert expected_reason == e.reason
        assert e.body is not None
        actual_body = json.dumps(e.body)
        assert actual_body == body
        return
    # make sure exception is not swallowed
    assert False, "Exception not caught"

def test_http_error_xml():
    expected_reason = ""
    body = '''<note>
<to>Tove</to>
<from>Jani</from>
<heading>Reminder</heading>
<body>Don't forget me this weekend!</body>
</note>
    '''
    resp =  TestException(http.HTTPStatus.FORBIDDEN.value, expected_reason, body)

    try:
        with api_exception_handler():
            raise resp
    except ServerException as e:
        assert expected_reason == e.reason
        assert e.body is not None
        assert not e.body # Body should be empty
        return
    # make sure exception is not swallowed
    assert False, "Exception not caught"


@pytest.fixture(name="silent_server_repo")
def fixture_silent_server_repo():
    """
    A repository on a server that accepts connections and never answers
    """
    with socket.create_server(("127.0.0.1", 0)) as server:
        host = f"http://127.0.0.1:{server.getsockname()[1]}"
        yield lakefs.Repository("repo", Client(username="user", password="password", host=host))


def test_request_timeout(silent_server_repo):
    with pytest.raises(LakeFSException) as exc_info:
        silent_server_repo.branch("branch").create("main", _request_timeout=0.1)
    assert isinstance(exc_info.value, RequestTimeoutException)
    # Handlers written for the urllib3 exception must keep working
    assert isinstance(exc_info.value, urllib3.exceptions.ReadTimeoutError)
    assert str(exc_info.value) == str(exc_info.value.__cause__)


def test_request_timeout_after_retries(silent_server_repo):
    # urllib3 retries GET requests, and wraps the last timeout in a MaxRetryError
    with pytest.raises(LakeFSException) as exc_info:
        list(silent_server_repo.branches(_request_timeout=0.1))
    assert isinstance(exc_info.value, RequestTimeoutException)
    assert isinstance(exc_info.value, urllib3.exceptions.MaxRetryError)
    assert isinstance(exc_info.value.reason, urllib3.exceptions.ReadTimeoutError)
    assert str(exc_info.value) == str(exc_info.value.__cause__)


_POOL = urllib3.HTTPConnectionPool("localhost")


@pytest.mark.parametrize("error", [
    urllib3.exceptions.ReadTimeoutError(_POOL, "/", "Read timed out."),
    urllib3.exceptions.ConnectTimeoutError("Connection timed out."),
    urllib3.exceptions.MaxRetryError(_POOL, "/", urllib3.exceptions.ConnectTimeoutError("Connection timed out.")),
])
def test_timeout_error_conversion(error):
    with pytest.raises(RequestTimeoutException) as exc_info:
        with api_exception_handler():
            raise error
    assert isinstance(exc_info.value, type(error))
    assert exc_info.value.args == error.args
    assert exc_info.value.__cause__ is error
    assert isinstance(pickle.loads(pickle.dumps(exc_info.value)), type(exc_info.value))


@pytest.mark.parametrize("error", [
    urllib3.exceptions.ProtocolError("Connection aborted."),
    # In urllib3 < 2.0 NewConnectionError is a subclass of ConnectTimeoutError
    urllib3.exceptions.MaxRetryError(
        _POOL, "/", urllib3.exceptions.NewConnectionError(_POOL, "Connection refused")),
])
def test_other_transport_errors_are_not_converted(error):
    with pytest.raises(type(error)) as exc_info:
        with api_exception_handler():
            raise error
    assert exc_info.value is error

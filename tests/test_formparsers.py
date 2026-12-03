from __future__ import annotations

import codecs
import os
import threading
from collections.abc import AsyncGenerator, Generator
from contextlib import AbstractContextManager, aclosing, nullcontext as does_not_raise
from io import BytesIO
from pathlib import Path
from tempfile import SpooledTemporaryFile
from typing import Any, ClassVar
from unittest import mock

import anyio
import pytest

from starlette.applications import Starlette
from starlette.datastructures import FormData, Headers, UploadFile
from starlette.exceptions import StarletteDeprecationWarning
from starlette.formparsers import FormMessage, FormParser, MultiPartException, MultiPartParser
from starlette.requests import ClientDisconnect, Request
from starlette.responses import JSONResponse
from starlette.routing import Mount
from starlette.types import ASGIApp, Message, Receive, Scope, Send
from tests.types import TestClientFactory


class ForceMultipartDict(dict[Any, Any]):
    def __bool__(self) -> bool:
        return True


# FORCE_MULTIPART is an empty dict that boolean-evaluates as `True`.
FORCE_MULTIPART = ForceMultipartDict()


async def app(scope: Scope, receive: Receive, send: Send) -> None:
    request = Request(scope, receive)
    data = await request.form()
    output: dict[str, Any] = {}
    for key, value in data.items():
        if isinstance(value, UploadFile):
            content = await value.read()
            output[key] = {
                "filename": value.filename,
                "size": value.size,
                "content": content.decode(),
                "content_type": value.content_type,
            }
        else:
            output[key] = value
    await request.close()
    response = JSONResponse(output)
    await response(scope, receive, send)


async def multi_items_app(scope: Scope, receive: Receive, send: Send) -> None:
    request = Request(scope, receive)
    data = await request.form()
    output: dict[str, list[Any]] = {}
    for key, value in data.multi_items():
        if key not in output:
            output[key] = []
        if isinstance(value, UploadFile):
            content = await value.read()
            output[key].append(
                {
                    "filename": value.filename,
                    "size": value.size,
                    "content": content.decode(),
                    "content_type": value.content_type,
                }
            )
        else:
            output[key].append(value)
    await request.close()
    response = JSONResponse(output)
    await response(scope, receive, send)


async def app_with_headers(scope: Scope, receive: Receive, send: Send) -> None:
    request = Request(scope, receive)
    data = await request.form()
    output: dict[str, Any] = {}
    for key, value in data.items():
        if isinstance(value, UploadFile):
            content = await value.read()
            output[key] = {
                "filename": value.filename,
                "size": value.size,
                "content": content.decode(),
                "content_type": value.content_type,
                "headers": list(value.headers.items()),
            }
        else:
            output[key] = value
    await request.close()
    response = JSONResponse(output)
    await response(scope, receive, send)


async def app_read_body(scope: Scope, receive: Receive, send: Send) -> None:
    request = Request(scope, receive)
    # Read bytes, to force request.stream() to return the already parsed body
    await request.body()
    data = await request.form()
    output = {}
    for key, value in data.items():
        output[key] = value
    await request.close()
    response = JSONResponse(output)
    await response(scope, receive, send)


async def app_monitor_thread(scope: Scope, receive: Receive, send: Send) -> None:
    """Helper app to monitor what thread the app was called on.

    This can later be used to validate thread/event loop operations.
    """
    request = Request(scope, receive)

    # Make sure we parse the form
    await request.form()
    await request.close()

    # Send back the current thread id
    response = JSONResponse({"thread_ident": threading.current_thread().ident})
    await response(scope, receive, send)


def make_app_max_parts(max_files: int = 1000, max_fields: int = 1000, max_part_size: int = 1024 * 1024) -> ASGIApp:
    async def app(scope: Scope, receive: Receive, send: Send) -> None:
        request = Request(scope, receive)
        data = await request.form(max_files=max_files, max_fields=max_fields, max_part_size=max_part_size)
        output: dict[str, Any] = {}
        for key, value in data.items():
            if isinstance(value, UploadFile):
                content = await value.read()
                output[key] = {
                    "filename": value.filename,
                    "size": value.size,
                    "content": content.decode(),
                    "content_type": value.content_type,
                }
            else:
                output[key] = value
        await request.close()
        response = JSONResponse(output)
        await response(scope, receive, send)

    return app


def test_multipart_request_data(tmpdir: Path, test_client_factory: TestClientFactory) -> None:
    client = test_client_factory(app)
    response = client.post("/", data={"some": "data"}, files=FORCE_MULTIPART)
    assert response.json() == {"some": "data"}


def test_multipart_request_files(tmpdir: Path, test_client_factory: TestClientFactory) -> None:
    path = os.path.join(tmpdir, "test.txt")
    with open(path, "wb") as file:
        file.write(b"<file content>")

    client = test_client_factory(app)
    with open(path, "rb") as f:
        response = client.post("/", files={"test": f})
        assert response.json() == {
            "test": {
                "filename": "test.txt",
                "size": 14,
                "content": "<file content>",
                "content_type": "text/plain",
            }
        }


def test_multipart_request_files_with_content_type(tmpdir: Path, test_client_factory: TestClientFactory) -> None:
    path = os.path.join(tmpdir, "test.txt")
    with open(path, "wb") as file:
        file.write(b"<file content>")

    client = test_client_factory(app)
    with open(path, "rb") as f:
        response = client.post("/", files={"test": ("test.txt", f, "text/plain")})
        assert response.json() == {
            "test": {
                "filename": "test.txt",
                "size": 14,
                "content": "<file content>",
                "content_type": "text/plain",
            }
        }


def test_multipart_request_multiple_files(tmpdir: Path, test_client_factory: TestClientFactory) -> None:
    path1 = os.path.join(tmpdir, "test1.txt")
    with open(path1, "wb") as file:
        file.write(b"<file1 content>")

    path2 = os.path.join(tmpdir, "test2.txt")
    with open(path2, "wb") as file:
        file.write(b"<file2 content>")

    client = test_client_factory(app)
    with open(path1, "rb") as f1, open(path2, "rb") as f2:
        response = client.post("/", files={"test1": f1, "test2": ("test2.txt", f2, "text/plain")})
        assert response.json() == {
            "test1": {
                "filename": "test1.txt",
                "size": 15,
                "content": "<file1 content>",
                "content_type": "text/plain",
            },
            "test2": {
                "filename": "test2.txt",
                "size": 15,
                "content": "<file2 content>",
                "content_type": "text/plain",
            },
        }


def test_multipart_request_multiple_files_with_headers(tmpdir: Path, test_client_factory: TestClientFactory) -> None:
    path1 = os.path.join(tmpdir, "test1.txt")
    with open(path1, "wb") as file:
        file.write(b"<file1 content>")

    path2 = os.path.join(tmpdir, "test2.txt")
    with open(path2, "wb") as file:
        file.write(b"<file2 content>")

    client = test_client_factory(app_with_headers)
    with open(path1, "rb") as f1, open(path2, "rb") as f2:
        response = client.post(
            "/",
            files=[
                ("test1", (None, f1)),
                ("test2", ("test2.txt", f2, "text/plain", {"x-custom": "f2"})),
            ],
        )
        assert response.json() == {
            "test1": "<file1 content>",
            "test2": {
                "filename": "test2.txt",
                "size": 15,
                "content": "<file2 content>",
                "content_type": "text/plain",
                "headers": [
                    [
                        "content-disposition",
                        'form-data; name="test2"; filename="test2.txt"',
                    ],
                    ["x-custom", "f2"],
                    ["content-type", "text/plain"],
                ],
            },
        }


def test_multi_items(tmpdir: Path, test_client_factory: TestClientFactory) -> None:
    path1 = os.path.join(tmpdir, "test1.txt")
    with open(path1, "wb") as file:
        file.write(b"<file1 content>")

    path2 = os.path.join(tmpdir, "test2.txt")
    with open(path2, "wb") as file:
        file.write(b"<file2 content>")

    client = test_client_factory(multi_items_app)
    with open(path1, "rb") as f1, open(path2, "rb") as f2:
        response = client.post(
            "/",
            data={"test1": "abc"},
            files=[("test1", f1), ("test1", ("test2.txt", f2, "text/plain"))],
        )
        assert response.json() == {
            "test1": [
                "abc",
                {
                    "filename": "test1.txt",
                    "size": 15,
                    "content": "<file1 content>",
                    "content_type": "text/plain",
                },
                {
                    "filename": "test2.txt",
                    "size": 15,
                    "content": "<file2 content>",
                    "content_type": "text/plain",
                },
            ]
        }


def test_multipart_request_mixed_files_and_data(tmpdir: Path, test_client_factory: TestClientFactory) -> None:
    client = test_client_factory(app)
    response = client.post(
        "/",
        data=(
            # data
            b"--a7f7ac8d4e2e437c877bb7b8d7cc549c\r\n"  # type: ignore
            b'Content-Disposition: form-data; name="field0"\r\n\r\n'
            b"value0\r\n"
            # file
            b"--a7f7ac8d4e2e437c877bb7b8d7cc549c\r\n"
            b'Content-Disposition: form-data; name="file"; filename="file.txt"\r\n'
            b"Content-Type: text/plain\r\n\r\n"
            b"<file content>\r\n"
            # data
            b"--a7f7ac8d4e2e437c877bb7b8d7cc549c\r\n"
            b'Content-Disposition: form-data; name="field1"\r\n\r\n'
            b"value1\r\n"
            b"--a7f7ac8d4e2e437c877bb7b8d7cc549c--\r\n"
        ),
        headers={"Content-Type": ("multipart/form-data; boundary=a7f7ac8d4e2e437c877bb7b8d7cc549c")},
    )
    assert response.json() == {
        "file": {
            "filename": "file.txt",
            "size": 14,
            "content": "<file content>",
            "content_type": "text/plain",
        },
        "field0": "value0",
        "field1": "value1",
    }


class ThreadTrackingSpooledTemporaryFile(SpooledTemporaryFile[bytes]):
    """Helper class to track which threads performed the rollover operation.

    This is not threadsafe/multi-test safe.
    """

    rollover_threads: ClassVar[set[int | None]] = set()

    def rollover(self) -> None:
        ThreadTrackingSpooledTemporaryFile.rollover_threads.add(threading.current_thread().ident)
        super().rollover()


@pytest.fixture
def mock_spooled_temporary_file() -> Generator[None]:
    try:
        with mock.patch("starlette.formparsers.SpooledTemporaryFile", ThreadTrackingSpooledTemporaryFile):
            yield
    finally:
        ThreadTrackingSpooledTemporaryFile.rollover_threads.clear()


def test_multipart_request_large_file_rollover_in_background_thread(
    mock_spooled_temporary_file: None, test_client_factory: TestClientFactory
) -> None:
    """Test that Spooled file rollovers happen in background threads."""
    data = BytesIO(b" " * (MultiPartParser.spool_max_size + 1))

    client = test_client_factory(app_monitor_thread)
    response = client.post("/", files=[("test_large", data)])
    assert response.status_code == 200

    # Parse the event thread id from the API response and ensure we have one
    app_thread_ident = response.json().get("thread_ident")
    assert app_thread_ident is not None

    # Ensure the app thread was not the same as the rollover one and that a rollover thread exists
    assert app_thread_ident not in ThreadTrackingSpooledTemporaryFile.rollover_threads
    assert len(ThreadTrackingSpooledTemporaryFile.rollover_threads) == 1


def test_multipart_request_with_charset_for_filename(tmpdir: Path, test_client_factory: TestClientFactory) -> None:
    client = test_client_factory(app)
    response = client.post(
        "/",
        data=(
            # file
            b"--a7f7ac8d4e2e437c877bb7b8d7cc549c\r\n"  # type: ignore
            b'Content-Disposition: form-data; name="file"; filename="\xe6\x96\x87\xe6\x9b\xb8.txt"\r\n'
            b"Content-Type: text/plain\r\n\r\n"
            b"<file content>\r\n"
            b"--a7f7ac8d4e2e437c877bb7b8d7cc549c--\r\n"
        ),
        headers={"Content-Type": ("multipart/form-data; charset=utf-8; boundary=a7f7ac8d4e2e437c877bb7b8d7cc549c")},
    )
    assert response.json() == {
        "file": {
            "filename": "文書.txt",
            "size": 14,
            "content": "<file content>",
            "content_type": "text/plain",
        }
    }


def test_multipart_request_without_charset_for_filename(tmpdir: Path, test_client_factory: TestClientFactory) -> None:
    client = test_client_factory(app)
    response = client.post(
        "/",
        data=(
            # file
            b"--a7f7ac8d4e2e437c877bb7b8d7cc549c\r\n"  # type: ignore
            b'Content-Disposition: form-data; name="file"; filename="\xe7\x94\xbb\xe5\x83\x8f.jpg"\r\n'
            b"Content-Type: image/jpeg\r\n\r\n"
            b"<file content>\r\n"
            b"--a7f7ac8d4e2e437c877bb7b8d7cc549c--\r\n"
        ),
        headers={"Content-Type": ("multipart/form-data; boundary=a7f7ac8d4e2e437c877bb7b8d7cc549c")},
    )
    assert response.json() == {
        "file": {
            "filename": "画像.jpg",
            "size": 14,
            "content": "<file content>",
            "content_type": "image/jpeg",
        }
    }


def test_multipart_request_with_encoded_value(tmpdir: Path, test_client_factory: TestClientFactory) -> None:
    client = test_client_factory(app)
    response = client.post(
        "/",
        data=(
            b"--20b303e711c4ab8c443184ac833ab00f\r\n"  # type: ignore
            b"Content-Disposition: form-data; "
            b'name="value"\r\n\r\n'
            b"Transf\xc3\xa9rer\r\n"
            b"--20b303e711c4ab8c443184ac833ab00f--\r\n"
        ),
        headers={"Content-Type": ("multipart/form-data; charset=utf-8; boundary=20b303e711c4ab8c443184ac833ab00f")},
    )
    assert response.json() == {"value": "Transférer"}


def test_urlencoded_request_data(tmpdir: Path, test_client_factory: TestClientFactory) -> None:
    client = test_client_factory(app)
    response = client.post("/", data={"some": "data"})
    assert response.json() == {"some": "data"}


def test_no_request_data(tmpdir: Path, test_client_factory: TestClientFactory) -> None:
    client = test_client_factory(app)
    response = client.post("/")
    assert response.json() == {}


def test_urlencoded_percent_encoding(tmpdir: Path, test_client_factory: TestClientFactory) -> None:
    client = test_client_factory(app)
    response = client.post("/", data={"some": "da ta"})
    assert response.json() == {"some": "da ta"}


def test_urlencoded_percent_encoding_keys(tmpdir: Path, test_client_factory: TestClientFactory) -> None:
    client = test_client_factory(app)
    response = client.post("/", data={"so me": "data"})
    assert response.json() == {"so me": "data"}


def test_urlencoded_multi_field_app_reads_body(tmpdir: Path, test_client_factory: TestClientFactory) -> None:
    client = test_client_factory(app_read_body)
    response = client.post("/", data={"some": "data", "second": "key pair"})
    assert response.json() == {"some": "data", "second": "key pair"}


def test_multipart_multi_field_app_reads_body(tmpdir: Path, test_client_factory: TestClientFactory) -> None:
    client = test_client_factory(app_read_body)
    response = client.post("/", data={"some": "data", "second": "key pair"}, files=FORCE_MULTIPART)
    assert response.json() == {"some": "data", "second": "key pair"}


@pytest.mark.parametrize(
    "app,expectation",
    [
        (app, pytest.raises(MultiPartException)),
        (Starlette(routes=[Mount("/", app=app)]), does_not_raise()),
    ],
)
def test_urlencoded_too_many_fields_raise(
    app: ASGIApp,
    expectation: AbstractContextManager[Exception],
    test_client_factory: TestClientFactory,
) -> None:
    client = test_client_factory(app)
    data = "&".join(f"N{i}=" for i in range(1001))
    with expectation:
        res = client.post(
            "/",
            content=data,
            headers={"Content-Type": "application/x-www-form-urlencoded"},
        )
        assert res.status_code == 400
        assert res.text == "Too many fields. Maximum number of fields is 1000."


@pytest.mark.parametrize(
    "app,expectation",
    [
        (app, pytest.raises(MultiPartException)),
        (Starlette(routes=[Mount("/", app=app)]), does_not_raise()),
    ],
)
def test_urlencoded_field_exceeds_max_part_size_raise(
    app: ASGIApp,
    expectation: AbstractContextManager[Exception],
    test_client_factory: TestClientFactory,
) -> None:
    client = test_client_factory(app)
    data = "field=" + "x" * (1024 * 1024 + 1)
    with expectation:
        res = client.post(
            "/",
            content=data,
            headers={"Content-Type": "application/x-www-form-urlencoded"},
        )
        assert res.status_code == 400
        assert res.text == "Field exceeded maximum size of 1024KB."


@pytest.mark.parametrize(
    "app,expectation",
    [
        (app, pytest.raises(MultiPartException)),
        (Starlette(routes=[Mount("/", app=app)]), does_not_raise()),
    ],
)
def test_urlencoded_field_name_exceeds_max_part_size_raise(
    app: ASGIApp,
    expectation: AbstractContextManager[Exception],
    test_client_factory: TestClientFactory,
) -> None:
    client = test_client_factory(app)
    data = "x" * (1024 * 1024 + 1) + "=value"
    with expectation:
        res = client.post(
            "/",
            content=data,
            headers={"Content-Type": "application/x-www-form-urlencoded"},
        )
        assert res.status_code == 400
        assert res.text == "Field exceeded maximum size of 1024KB."


@pytest.mark.parametrize(
    "app,expectation",
    [
        (make_app_max_parts(max_fields=1), pytest.raises(MultiPartException)),
        (
            Starlette(routes=[Mount("/", app=make_app_max_parts(max_fields=1))]),
            does_not_raise(),
        ),
    ],
)
def test_urlencoded_max_fields_is_customizable(
    app: ASGIApp,
    expectation: AbstractContextManager[Exception],
    test_client_factory: TestClientFactory,
) -> None:
    client = test_client_factory(app)
    with expectation:
        res = client.post(
            "/",
            content="a=1&b=2",
            headers={"Content-Type": "application/x-www-form-urlencoded"},
        )
        assert res.status_code == 400
        assert res.text == "Too many fields. Maximum number of fields is 1."


@pytest.mark.parametrize(
    "app,expectation",
    [
        (make_app_max_parts(max_part_size=1024 * 10), pytest.raises(MultiPartException)),
        (
            Starlette(routes=[Mount("/", app=make_app_max_parts(max_part_size=1024 * 10))]),
            does_not_raise(),
        ),
    ],
)
def test_urlencoded_max_part_size_is_customizable(
    app: ASGIApp,
    expectation: AbstractContextManager[Exception],
    test_client_factory: TestClientFactory,
) -> None:
    client = test_client_factory(app)
    with expectation:
        res = client.post(
            "/",
            content="field=" + "x" * (1024 * 10 + 1),
            headers={"Content-Type": "application/x-www-form-urlencoded"},
        )
        assert res.status_code == 400
        assert res.text == "Field exceeded maximum size of 10KB."


@pytest.mark.anyio
async def test_urlencoded_limits_stop_parsing_within_a_single_chunk() -> None:
    async def single_chunk(body: bytes) -> AsyncGenerator[bytes, None]:
        yield body

    headers = Headers({"content-type": "application/x-www-form-urlencoded"})

    too_many = "&".join(f"f{i}=" for i in range(100_000)).encode()
    stream = single_chunk(too_many)
    parser = FormParser(headers, stream, max_fields=10)
    with pytest.raises(MultiPartException, match="Too many fields"):
        await parser.parse()
    await stream.aclose()
    assert parser._current_fields == 11

    too_big = ("field=" + "x" * (1024 * 1024 * 50)).encode()
    stream = single_chunk(too_big)
    parser = FormParser(headers, stream, max_part_size=1024)
    with pytest.raises(MultiPartException, match="Field exceeded maximum size"):
        await parser.parse()
    await stream.aclose()
    assert len(parser._field_value) <= 1024


@pytest.mark.parametrize(
    "charset,value,expected",
    [
        ("utf-8", b"\xc4\x99\xc5\xbc\xc4\x87", "ężć"),
        ("utf-8", b"\xe9", "é"),
        ("invalid-charset", b"\xe9", "é"),
    ],
)
def test_multipart_request_decodes_charset(
    charset: str, value: bytes, expected: str, test_client_factory: TestClientFactory
) -> None:
    content = b'--boundary\r\nContent-Disposition: form-data; name="value"\r\n\r\n' + value + b"\r\n--boundary--\r\n"
    client = test_client_factory(app)
    response = client.post(
        "/",
        content=content,
        headers={"Content-Type": f"multipart/form-data; charset={charset}; boundary=boundary"},
    )
    assert response.status_code == 200
    assert response.json() == {"value": expected}


def test_multipart_request_resolves_charset_once(test_client_factory: TestClientFactory) -> None:
    charset = "starlette-test-invalid-charset"
    codec_searches: list[str] = []

    def search_codec(encoding: str) -> codecs.CodecInfo | None:
        codec_searches.append(encoding)
        return None

    content = (
        b'--boundary\r\nContent-Disposition: form-data; name="one"\r\n\r\none\r\n'
        b'--boundary\r\nContent-Disposition: form-data; name="two"\r\n\r\ntwo\r\n'
        b"--boundary--\r\n"
    )
    codecs.register(search_codec)
    try:
        client = test_client_factory(app)
        response = client.post(
            "/",
            content=content,
            headers={"Content-Type": f"multipart/form-data; charset={charset}; boundary=boundary"},
        )
    finally:
        codecs.unregister(search_codec)

    assert response.status_code == 200
    assert response.json() == {"one": "one", "two": "two"}
    assert len(codec_searches) == 1


@pytest.mark.parametrize(
    "app,expectation",
    [
        (app, pytest.raises(MultiPartException)),
        (Starlette(routes=[Mount("/", app=app)]), does_not_raise()),
    ],
)
def test_missing_boundary_parameter(
    app: ASGIApp,
    expectation: AbstractContextManager[Exception],
    test_client_factory: TestClientFactory,
) -> None:
    client = test_client_factory(app)
    with expectation:
        res = client.post(
            "/",
            data=(
                # file
                b'Content-Disposition: form-data; name="file"; filename="\xe6\x96\x87\xe6\x9b\xb8.txt"\r\n'  # type: ignore
                b"Content-Type: text/plain\r\n\r\n"
                b"<file content>\r\n"
            ),
            headers={"Content-Type": "multipart/form-data; charset=utf-8"},
        )
        assert res.status_code == 400
        assert res.text == "Missing boundary in multipart."


@pytest.mark.parametrize(
    "app,expectation",
    [
        (app, pytest.raises(MultiPartException)),
        (Starlette(routes=[Mount("/", app=app)]), does_not_raise()),
    ],
)
def test_multipart_boundary_exceeds_limit(
    app: ASGIApp,
    expectation: AbstractContextManager[Exception],
    test_client_factory: TestClientFactory,
) -> None:
    client = test_client_factory(app)
    boundary = "X" * 257
    with expectation:
        response = client.post(
            "/",
            content=f"--{boundary}\r\n\r\n--{boundary}--\r\n".encode(),
            headers={"Content-Type": f"multipart/form-data; boundary={boundary}"},
        )
        assert response.status_code == 400
        assert response.text == "Invalid multipart data."


@pytest.mark.parametrize(
    "app,expectation",
    [
        (app, pytest.raises(MultiPartException)),
        (Starlette(routes=[Mount("/", app=app)]), does_not_raise()),
    ],
)
def test_multipart_headers_exceed_limit(
    app: ASGIApp,
    expectation: AbstractContextManager[Exception],
    test_client_factory: TestClientFactory,
) -> None:
    client = test_client_factory(app)
    extra_headers = b"".join(f"X-Extra-{index}: value\r\n".encode() for index in range(8))
    with expectation:
        response = client.post(
            "/",
            content=(
                b"--boundary\r\n"
                b'Content-Disposition: form-data; name="field"\r\n' + extra_headers + b"\r\nvalue\r\n--boundary--\r\n"
            ),
            headers={"Content-Type": "multipart/form-data; boundary=boundary"},
        )
        assert response.status_code == 400
        assert response.text == "Invalid multipart data."


@pytest.mark.parametrize(
    "app,expectation",
    [
        (app, pytest.raises(MultiPartException)),
        (Starlette(routes=[Mount("/", app=app)]), does_not_raise()),
    ],
)
def test_missing_name_parameter_on_content_disposition(
    app: ASGIApp,
    expectation: AbstractContextManager[Exception],
    test_client_factory: TestClientFactory,
) -> None:
    client = test_client_factory(app)
    with expectation:
        res = client.post(
            "/",
            data=(
                # data
                b"--a7f7ac8d4e2e437c877bb7b8d7cc549c\r\n"  # type: ignore
                b'Content-Disposition: form-data; ="field0"\r\n\r\n'
                b"value0\r\n"
            ),
            headers={"Content-Type": ("multipart/form-data; boundary=a7f7ac8d4e2e437c877bb7b8d7cc549c")},
        )
        assert res.status_code == 400
        assert res.text == 'The Content-Disposition header field "name" must be provided.'


@pytest.mark.parametrize(
    "app,expectation",
    [
        (app, pytest.raises(MultiPartException)),
        (Starlette(routes=[Mount("/", app=app)]), does_not_raise()),
    ],
)
def test_too_many_fields_raise(
    app: ASGIApp,
    expectation: AbstractContextManager[Exception],
    test_client_factory: TestClientFactory,
) -> None:
    client = test_client_factory(app)
    fields = []
    for i in range(1001):
        fields.append(f'--B\r\nContent-Disposition: form-data; name="N{i}";\r\n\r\n\r\n')
    data = "".join(fields).encode("utf-8")
    with expectation:
        res = client.post(
            "/",
            data=data,  # type: ignore
            headers={"Content-Type": ("multipart/form-data; boundary=B")},
        )
        assert res.status_code == 400
        assert res.text == "Too many fields. Maximum number of fields is 1000."


@pytest.mark.parametrize(
    "app,expectation",
    [
        (app, pytest.raises(MultiPartException)),
        (Starlette(routes=[Mount("/", app=app)]), does_not_raise()),
    ],
)
def test_too_many_files_raise(
    app: ASGIApp,
    expectation: AbstractContextManager[Exception],
    test_client_factory: TestClientFactory,
) -> None:
    client = test_client_factory(app)
    fields = []
    for i in range(1001):
        fields.append(f'--B\r\nContent-Disposition: form-data; name="N{i}"; filename="F{i}";\r\n\r\n\r\n')
    data = "".join(fields).encode("utf-8")
    with expectation:
        res = client.post(
            "/",
            data=data,  # type: ignore
            headers={"Content-Type": ("multipart/form-data; boundary=B")},
        )
        assert res.status_code == 400
        assert res.text == "Too many files. Maximum number of files is 1000."


@pytest.mark.parametrize(
    "app,expectation",
    [
        (app, pytest.raises(MultiPartException)),
        (Starlette(routes=[Mount("/", app=app)]), does_not_raise()),
    ],
)
def test_too_many_files_single_field_raise(
    app: ASGIApp,
    expectation: AbstractContextManager[Exception],
    test_client_factory: TestClientFactory,
) -> None:
    client = test_client_factory(app)
    fields = []
    for i in range(1001):
        # This uses the same field name "N" for all files, equivalent to a
        # multifile upload form field
        fields.append(f'--B\r\nContent-Disposition: form-data; name="N"; filename="F{i}";\r\n\r\n\r\n')
    data = "".join(fields).encode("utf-8")
    with expectation:
        res = client.post(
            "/",
            data=data,  # type: ignore
            headers={"Content-Type": ("multipart/form-data; boundary=B")},
        )
        assert res.status_code == 400
        assert res.text == "Too many files. Maximum number of files is 1000."


@pytest.mark.parametrize(
    "app,expectation",
    [
        (app, pytest.raises(MultiPartException)),
        (Starlette(routes=[Mount("/", app=app)]), does_not_raise()),
    ],
)
def test_too_many_files_and_fields_raise(
    app: ASGIApp,
    expectation: AbstractContextManager[Exception],
    test_client_factory: TestClientFactory,
) -> None:
    client = test_client_factory(app)
    fields = []
    for i in range(1001):
        fields.append(f'--B\r\nContent-Disposition: form-data; name="F{i}"; filename="F{i}";\r\n\r\n\r\n')
        fields.append(f'--B\r\nContent-Disposition: form-data; name="N{i}";\r\n\r\n\r\n')
    data = "".join(fields).encode("utf-8")
    with expectation:
        res = client.post(
            "/",
            data=data,  # type: ignore
            headers={"Content-Type": ("multipart/form-data; boundary=B")},
        )
        assert res.status_code == 400
        assert res.text == "Too many files. Maximum number of files is 1000."


@pytest.mark.parametrize(
    "app,expectation",
    [
        (make_app_max_parts(max_fields=1), pytest.raises(MultiPartException)),
        (
            Starlette(routes=[Mount("/", app=make_app_max_parts(max_fields=1))]),
            does_not_raise(),
        ),
    ],
)
def test_max_fields_is_customizable_low_raises(
    app: ASGIApp,
    expectation: AbstractContextManager[Exception],
    test_client_factory: TestClientFactory,
) -> None:
    client = test_client_factory(app)
    fields = []
    for i in range(2):
        fields.append(f'--B\r\nContent-Disposition: form-data; name="N{i}";\r\n\r\n\r\n')
    data = "".join(fields).encode("utf-8")
    with expectation:
        res = client.post(
            "/",
            data=data,  # type: ignore
            headers={"Content-Type": ("multipart/form-data; boundary=B")},
        )
        assert res.status_code == 400
        assert res.text == "Too many fields. Maximum number of fields is 1."


@pytest.mark.parametrize(
    "app,expectation",
    [
        (make_app_max_parts(max_files=1), pytest.raises(MultiPartException)),
        (
            Starlette(routes=[Mount("/", app=make_app_max_parts(max_files=1))]),
            does_not_raise(),
        ),
    ],
)
def test_max_files_is_customizable_low_raises(
    app: ASGIApp,
    expectation: AbstractContextManager[Exception],
    test_client_factory: TestClientFactory,
) -> None:
    client = test_client_factory(app)
    fields = []
    for i in range(2):
        fields.append(f'--B\r\nContent-Disposition: form-data; name="F{i}"; filename="F{i}";\r\n\r\n\r\n')
    data = "".join(fields).encode("utf-8")
    with expectation:
        res = client.post(
            "/",
            data=data,  # type: ignore
            headers={"Content-Type": ("multipart/form-data; boundary=B")},
        )
        assert res.status_code == 400
        assert res.text == "Too many files. Maximum number of files is 1."


def test_max_fields_is_customizable_high(test_client_factory: TestClientFactory) -> None:
    client = test_client_factory(make_app_max_parts(max_fields=2000, max_files=2000))
    fields = []
    for i in range(2000):
        fields.append(f'--B\r\nContent-Disposition: form-data; name="N{i}";\r\n\r\n\r\n')
        fields.append(f'--B\r\nContent-Disposition: form-data; name="F{i}"; filename="F{i}";\r\n\r\n\r\n')
    data = "".join(fields).encode("utf-8")
    data += b"--B--\r\n"
    res = client.post(
        "/",
        data=data,  # type: ignore
        headers={"Content-Type": ("multipart/form-data; boundary=B")},
    )
    assert res.status_code == 200
    res_data = res.json()
    assert res_data["N1999"] == ""
    assert res_data["F1999"] == {
        "filename": "F1999",
        "size": 0,
        "content": "",
        "content_type": None,
    }


@pytest.mark.parametrize(
    "app,expectation",
    [
        (app, pytest.raises(MultiPartException)),
        (Starlette(routes=[Mount("/", app=app)]), does_not_raise()),
    ],
)
def test_max_part_size_exceeds_limit(
    app: ASGIApp,
    expectation: AbstractContextManager[Exception],
    test_client_factory: TestClientFactory,
) -> None:
    client = test_client_factory(app)
    boundary = "------------------------4K1ON9fZkj9uCUmqLHRbbR"

    multipart_data = (
        f"--{boundary}\r\n"
        f'Content-Disposition: form-data; name="small"\r\n\r\n'
        "small content\r\n"
        f"--{boundary}\r\n"
        f'Content-Disposition: form-data; name="large"\r\n\r\n'
        + ("x" * 1024 * 1024 + "x")  # 1MB + 1 byte of data
        + "\r\n"
        f"--{boundary}--\r\n"
    ).encode("utf-8")

    headers = {
        "Content-Type": f"multipart/form-data; boundary={boundary}",
        "Transfer-Encoding": "chunked",
    }

    with expectation:
        response = client.post("/", data=multipart_data, headers=headers)  # type: ignore
        assert response.status_code == 400
        assert response.text == "Part exceeded maximum size of 1024KB."


@pytest.mark.parametrize(
    "app,expectation",
    [
        (make_app_max_parts(max_part_size=1024 * 10), pytest.raises(MultiPartException)),
        (
            Starlette(routes=[Mount("/", app=make_app_max_parts(max_part_size=1024 * 10))]),
            does_not_raise(),
        ),
    ],
)
def test_max_part_size_exceeds_custom_limit(
    app: ASGIApp,
    expectation: AbstractContextManager[Exception],
    test_client_factory: TestClientFactory,
) -> None:
    client = test_client_factory(app)
    boundary = "------------------------4K1ON9fZkj9uCUmqLHRbbR"

    multipart_data = (
        f"--{boundary}\r\n"
        f'Content-Disposition: form-data; name="small"\r\n\r\n'
        "small content\r\n"
        f"--{boundary}\r\n"
        f'Content-Disposition: form-data; name="large"\r\n\r\n'
        + ("x" * 1024 * 10 + "x")  # 1MB + 1 byte of data
        + "\r\n"
        f"--{boundary}--\r\n"
    ).encode("utf-8")

    headers = {
        "Content-Type": f"multipart/form-data; boundary={boundary}",
        "Transfer-Encoding": "chunked",
    }

    with expectation:
        response = client.post("/", content=multipart_data, headers=headers)
        assert response.status_code == 400
        assert response.text == "Part exceeded maximum size of 10KB."


@pytest.mark.anyio
async def test_multipart_closes_tempfile_on_stream_error() -> None:
    async def stream() -> AsyncGenerator[bytes, None]:
        yield (
            b"--boundary\r\n"
            b'Content-Disposition: form-data; name="file"; filename="example.txt"\r\n'
            b"Content-Type: text/plain\r\n\r\n"
            b"content"
        )
        raise RuntimeError("stream failed")

    parser = MultiPartParser(
        Headers({"Content-Type": "multipart/form-data; boundary=boundary"}),
        stream(),
    )
    tempfile = SpooledTemporaryFile[bytes]()

    with (
        mock.patch("starlette.formparsers.SpooledTemporaryFile", return_value=tempfile),
        pytest.raises(RuntimeError, match="stream failed"),
    ):
        await parser.parse()

    assert tempfile.closed


def test_multipart_closes_tempfile_on_oserror(
    test_client_factory: TestClientFactory,
) -> None:
    """Temporary files must be closed when an OSError (e.g. disk full) is raised during parsing."""
    close_called = False

    class FailingSpooledTemporaryFile(SpooledTemporaryFile[bytes]):
        def write(self, s: Any) -> int:
            raise OSError("disk full")

        def close(self) -> None:
            nonlocal close_called
            close_called = True
            super().close()

    async def error_app(scope: Scope, receive: Receive, send: Send) -> None:
        request = Request(scope, receive)
        with mock.patch("starlette.formparsers.SpooledTemporaryFile", FailingSpooledTemporaryFile):
            await request.form()

    client = test_client_factory(error_app)
    boundary = "a7f7ac8d4e2e437c877bb7b8d7cc549c"
    content = (
        f"--{boundary}\r\n"
        f'Content-Disposition: form-data; name="file"; filename="test.txt"\r\n'
        f"Content-Type: text/plain\r\n\r\n"
        f"file content\r\n"
        f"--{boundary}--\r\n"
    ).encode()
    headers = {"Content-Type": f"multipart/form-data; boundary={boundary}"}

    with pytest.raises(OSError, match="disk full"):
        client.post("/", content=content, headers=headers)

    assert close_called


def test_form_message_is_deprecated() -> None:
    with pytest.warns(StarletteDeprecationWarning, match="`FormMessage` is deprecated"):
        FormMessage(1)


@pytest.mark.anyio
async def test_urlencoded_stream_without_empty_final_chunk() -> None:
    async def stream() -> AsyncGenerator[bytes, None]:
        yield b"first=one&second=two"

    parser = FormParser(Headers({"content-type": "application/x-www-form-urlencoded"}), stream())
    assert await parser.parse() == FormData([("first", "one"), ("second", "two")])


# ---------------------------------------------------------------------------
# Request.iter_form_parts()
# ---------------------------------------------------------------------------


def _request(messages: list[Message], *, content_type: str) -> Request:
    async def receive() -> Message:
        return messages.pop(0)

    scope: Scope = {
        "type": "http",
        "http_version": "1.1",
        "method": "POST",
        "path": "/",
        "headers": [(b"content-type", content_type.encode("latin-1"))],
    }
    return Request(scope, receive)


def _chunked_messages(chunks: list[bytes]) -> list[Message]:
    messages: list[Message] = [{"type": "http.request", "body": chunk, "more_body": True} for chunk in chunks[:-1]]
    messages.append({"type": "http.request", "body": chunks[-1]})
    return messages


@pytest.mark.anyio
async def test_iter_form_parts_yields_first_field_before_rest_of_body() -> None:
    # The first part (an options field), including its closing boundary, is
    # delivered in its own ASGI chunk. The second chunk, containing the file
    # upload, is only released after the first part has already been yielded.
    chunks = [
        b'--B\r\nContent-Disposition: form-data; name="option"\r\n\r\nearly\r\n--B\r\n',
        b'Content-Disposition: form-data; name="file"; filename="f.txt"\r\n'
        b"Content-Type: text/plain\r\n\r\n"
        b"file contents\r\n",
        b"--B--\r\n",
    ]
    messages = _chunked_messages(chunks)
    second_chunk_ready = anyio.Event()
    received_after_first = 0

    async def receive() -> Message:
        nonlocal received_after_first
        message = messages.pop(0)
        if message["body"] == chunks[1]:
            # Do not hand over the file chunk until the caller explicitly lets
            # the request continue, proving the first part arrived early.
            await second_chunk_ready.wait()
            received_after_first += 1
        return message

    scope: Scope = {
        "type": "http",
        "http_version": "1.1",
        "method": "POST",
        "path": "/",
        "headers": [(b"content-type", b"multipart/form-data; boundary=B")],
    }
    request = Request(scope, receive)

    parts = request.iter_form_parts()
    try:
        with anyio.fail_after(5):
            name, value = await parts.__anext__()
        assert (name, value) == ("option", "early")
        assert received_after_first == 0
    finally:
        # Release the remaining chunks and close the generator without
        # consuming them.
        second_chunk_ready.set()
        await parts.aclose()
    assert received_after_first == 0


@pytest.mark.anyio
async def test_iter_form_parts_keeps_repeated_field_order() -> None:
    chunks = [
        b"--B\r\n"
        b'Content-Disposition: form-data; name="dup"\r\n\r\n'
        b"one\r\n"
        b"--B\r\n"
        b'Content-Disposition: form-data; name="dup"\r\n\r\n',
        b'two\r\n--B\r\nContent-Disposition: form-data; name="dup"\r\n\r\nthree\r\n--B--\r\n',
    ]
    request = _request(_chunked_messages(chunks), content_type="multipart/form-data; boundary=B")

    async with aclosing(request.iter_form_parts()) as parts:
        collected = [(name, value) async for name, value in parts]

    assert collected == [("dup", "one"), ("dup", "two"), ("dup", "three")]


@pytest.mark.anyio
async def test_iter_form_parts_file_is_uploadfile_and_readable() -> None:
    chunks = [
        b"--B\r\n"
        b'Content-Disposition: form-data; name="option"\r\n\r\n'
        b"value\r\n"
        b"--B\r\n"
        b'Content-Disposition: form-data; name="file"; filename="f.txt"\r\n'
        b"Content-Type: text/plain\r\n\r\n",
        b"file contents\r\n--B--\r\n",
    ]
    request = _request(_chunked_messages(chunks), content_type="multipart/form-data; boundary=B")

    received: list[tuple[str, Any]] = []
    async with aclosing(request.iter_form_parts()) as parts:
        async for name, value in parts:
            received.append((name, value))

    assert len(received) == 2
    assert received[0] == ("option", "value")
    name, upload = received[1]
    assert name == "file"
    assert isinstance(upload, UploadFile)
    assert upload.filename == "f.txt"
    assert upload.content_type == "text/plain"
    # The parser finished the part before handing it out, so the whole content
    # is available and the file position has been rewound.
    assert await upload.read() == b"file contents"
    await upload.close()


@pytest.mark.anyio
async def test_iter_form_parts_early_close_closes_unhanded_files() -> None:
    tempfiles: list[SpooledTemporaryFile[bytes]] = []

    def tracking_spooled(*args: Any, **kwargs: Any) -> SpooledTemporaryFile[bytes]:
        tempfile = SpooledTemporaryFile(*args, **kwargs)
        tempfiles.append(tempfile)
        return tempfile

    chunks = [
        b"--B\r\n"
        b'Content-Disposition: form-data; name="file1"; filename="a.txt"\r\n\r\n'
        b"aaa\r\n"
        b"--B\r\n"
        b'Content-Disposition: form-data; name="file2"; filename="b.txt"\r\n\r\n'
        b"bbb\r\n"
        b"--B--\r\n",
    ]
    request = _request(_chunked_messages(chunks), content_type="multipart/form-data; boundary=B")

    with mock.patch("starlette.formparsers.SpooledTemporaryFile", side_effect=tracking_spooled):
        parts = request.iter_form_parts()
        name, upload = await parts.__anext__()
        assert name == "file1"
        assert isinstance(upload, UploadFile)
        # The first file was handed out, so it is caller-owned and stays open.
        assert not upload.file.closed
        await parts.aclose()

    assert len(tempfiles) == 2
    # The file that was never handed out must have been closed by the parser.
    assert tempfiles[1].closed
    # The yielded file stays open until the caller closes it.
    assert not tempfiles[0].closed
    await upload.close()
    assert tempfiles[0].closed


@pytest.mark.anyio
async def test_iter_form_parts_early_close_after_text_field() -> None:
    chunks = [
        b"--B\r\n"
        b'Content-Disposition: form-data; name="option"\r\n\r\n'
        b"value\r\n"
        b"--B\r\n"
        b'Content-Disposition: form-data; name="file"; filename="f.txt"\r\n\r\n'
        b"contents\r\n"
        b"--B--\r\n",
    ]
    request = _request(_chunked_messages(chunks), content_type="multipart/form-data; boundary=B")

    parts = request.iter_form_parts()
    assert await parts.__anext__() == ("option", "value")
    # No files have been opened yet, so closing is a no-op but must not raise.
    await parts.aclose()


@pytest.mark.anyio
async def test_iter_form_parts_closes_files_on_client_disconnect() -> None:
    tempfile = SpooledTemporaryFile[bytes]()
    messages: list[Message] = [
        {
            "type": "http.request",
            "body": (b'--B\r\nContent-Disposition: form-data; name="file"; filename="f.txt"\r\n\r\npartial'),
            "more_body": True,
        },
        {"type": "http.disconnect"},
    ]
    request = _request(messages, content_type="multipart/form-data; boundary=B")

    with (
        mock.patch("starlette.formparsers.SpooledTemporaryFile", return_value=tempfile),
        pytest.raises(ClientDisconnect),
    ):
        async with aclosing(request.iter_form_parts()) as parts:
            async for _ in parts:
                pass

    assert tempfile.closed


@pytest.mark.anyio
async def test_iter_form_parts_closes_files_on_parse_error() -> None:
    close_called = False

    class FailingSpooledTemporaryFile(SpooledTemporaryFile[bytes]):
        def write(self, s: Any) -> int:
            raise OSError("disk full")

        def close(self) -> None:
            nonlocal close_called
            close_called = True
            super().close()

    chunks = [
        b'--B\r\nContent-Disposition: form-data; name="file"; filename="f.txt"\r\n\r\ncontents\r\n--B--\r\n',
    ]
    request = _request(
        _chunked_messages(chunks),
        content_type="multipart/form-data; boundary=B",
    )

    with (
        mock.patch("starlette.formparsers.SpooledTemporaryFile", FailingSpooledTemporaryFile),
        pytest.raises(OSError, match="disk full"),
    ):
        async with aclosing(request.iter_form_parts()) as parts:
            async for _ in parts:
                pass

    assert close_called


@pytest.mark.anyio
async def test_iter_form_parts_urlencoded_streams_fields() -> None:
    chunks = [b"first=one&", b"second=two", b"&third=three"]
    request = _request(
        _chunked_messages(chunks),
        content_type="application/x-www-form-urlencoded",
    )

    async with aclosing(request.iter_form_parts()) as parts:
        collected = [(name, value) async for name, value in parts]

    assert collected == [("first", "one"), ("second", "two"), ("third", "three")]


@pytest.mark.anyio
async def test_iter_form_parts_urlencoded_early_close() -> None:
    chunks = [b"first=one&second=two&third=three"]
    request = _request(
        _chunked_messages(chunks),
        content_type="application/x-www-form-urlencoded",
    )

    parts = request.iter_form_parts()
    assert await parts.__anext__() == ("first", "one")
    await parts.aclose()


@pytest.mark.anyio
async def test_iter_form_parts_yields_nothing_for_other_content_types() -> None:
    request = _request(_chunked_messages([b'{"hello": "world"}']), content_type="application/json")

    async with aclosing(request.iter_form_parts()) as parts:
        assert [item async for item in parts] == []


@pytest.mark.anyio
async def test_iter_form_parts_applies_configurable_limits() -> None:
    chunks = [
        b"--B\r\n"
        b'Content-Disposition: form-data; name="one"\r\n\r\n'
        b"1\r\n"
        b"--B\r\n"
        b'Content-Disposition: form-data; name="two"\r\n\r\n'
        b"2\r\n"
        b"--B--\r\n",
    ]
    request = _request(_chunked_messages(chunks), content_type="multipart/form-data; boundary=B")

    with pytest.raises(MultiPartException, match="Too many fields"):
        async with aclosing(request.iter_form_parts(max_fields=1)) as parts:
            async for _ in parts:
                pass


@pytest.mark.anyio
async def test_iter_form_parts_matches_form_output() -> None:
    chunks = [
        b"--B\r\n"
        b'Content-Disposition: form-data; name="field0"\r\n\r\n'
        b"value0\r\n"
        b"--B\r\n"
        b'Content-Disposition: form-data; name="file"; filename="file.txt"\r\n'
        b"Content-Type: text/plain\r\n\r\n",
        b"<file content>\r\n--B--\r\n",
    ]
    content_type = "multipart/form-data; boundary=B"

    streamed_request = _request(_chunked_messages(chunks), content_type=content_type)
    items: list[tuple[str, Any]] = []
    async with aclosing(streamed_request.iter_form_parts()) as parts:
        async for name, value in parts:
            items.append((name, value))

    assert [name for name, _ in items] == ["field0", "file"]
    assert items[0] == ("field0", "value0")
    name, upload = items[1]
    assert name == "file"
    assert isinstance(upload, UploadFile)
    assert await upload.read() == b"<file content>"
    await upload.close()

    # `form()` must produce the same parts in the same order.
    form_request = _request(_chunked_messages(chunks), content_type=content_type)
    form = await form_request.form()
    await form_request.close()
    assert form.multi_items()[0] == ("field0", "value0")
    form_file = form.multi_items()[1][1]
    assert isinstance(form_file, UploadFile)
    assert form_file.filename == "file.txt"


@pytest.mark.anyio
async def test_multipart_iter_parts_closes_files_on_early_close() -> None:
    tempfile = SpooledTemporaryFile[bytes]()

    async def stream() -> AsyncGenerator[bytes, None]:
        yield (
            b"--boundary\r\n"
            b'Content-Disposition: form-data; name="file"; filename="example.txt"\r\n'
            b"Content-Type: text/plain\r\n\r\n"
            b"content\r\n"
            b"--boundary--\r\n"
        )

    body = stream()
    parser = MultiPartParser(
        Headers({"Content-Type": "multipart/form-data; boundary=boundary"}),
        body,
    )

    with mock.patch("starlette.formparsers.SpooledTemporaryFile", return_value=tempfile):
        async with aclosing(parser.iter_parts()) as parts:
            name, upload = await parts.__anext__()
            assert name == "file"
            assert isinstance(upload, UploadFile)
            # The yielded file is caller-owned: the parser must not close it...
            await parts.aclose()
        assert not tempfile.closed
        # ...but closing it explicitly works.
        await upload.close()
        assert tempfile.closed
    await body.aclose()


def test_iter_form_parts_via_test_client(test_client_factory: TestClientFactory) -> None:
    async def streaming_app(scope: Scope, receive: Receive, send: Send) -> None:
        request = Request(scope, receive)
        output: list[Any] = []
        async with aclosing(request.iter_form_parts()) as parts:
            async for name, value in parts:
                if isinstance(value, UploadFile):
                    output.append(
                        {
                            "name": name,
                            "filename": value.filename,
                            "content": (await value.read()).decode(),
                        }
                    )
                    await value.close()
                else:
                    output.append({"name": name, "value": value})
        await JSONResponse(output)(scope, receive, send)

    client = test_client_factory(streaming_app)
    response = client.post(
        "/",
        data={"option": "early"},
        files={"file": ("f.txt", b"file contents", "text/plain")},
    )
    assert response.status_code == 200
    assert response.json() == [
        {"name": "option", "value": "early"},
        {"name": "file", "filename": "f.txt", "content": "file contents"},
    ]


def test_iter_form_parts_raises_http_400_inside_app(test_client_factory: TestClientFactory) -> None:
    async def limited_app(scope: Scope, receive: Receive, send: Send) -> None:
        request = Request(scope, receive)
        async with aclosing(request.iter_form_parts(max_fields=1)) as parts:
            async for _ in parts:
                pass

    # Wrapping the raw ASGI app in a Starlette application puts `"app"` in the
    # scope, so `MultiPartException` is translated into an HTTP 400 response.
    client = test_client_factory(Starlette(routes=[Mount("/", app=limited_app)]))
    response = client.post(
        "/",
        data=(
            b"--B\r\n"
            b'Content-Disposition: form-data; name="one"\r\n\r\n1\r\n'
            b"--B\r\n"
            b'Content-Disposition: form-data; name="two"\r\n\r\n2\r\n'
            b"--B--\r\n"
        ),
        headers={"Content-Type": "multipart/form-data; boundary=B"},
    )
    assert response.status_code == 400
    assert response.text == "Too many fields. Maximum number of fields is 1."


def test_iter_form_parts_raw_app_reraises_multipart_exception(
    test_client_factory: TestClientFactory,
) -> None:
    async def limited_app(scope: Scope, receive: Receive, send: Send) -> None:
        request = Request(scope, receive)
        async with aclosing(request.iter_form_parts(max_fields=1)) as parts:
            async for _ in parts:
                pass

    # Without an application in the scope, the parser exception propagates.
    client = test_client_factory(limited_app)
    with pytest.raises(MultiPartException, match="Too many fields"):
        client.post(
            "/",
            data=(
                b"--B\r\n"
                b'Content-Disposition: form-data; name="one"\r\n\r\n1\r\n'
                b"--B\r\n"
                b'Content-Disposition: form-data; name="two"\r\n\r\n2\r\n'
                b"--B--\r\n"
            ),
            headers={"Content-Type": "multipart/form-data; boundary=B"},
        )

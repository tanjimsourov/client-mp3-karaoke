"""Upload MP3s, process through the karaoke API, verify local output, then ACK."""

from __future__ import annotations

import argparse
from collections import deque
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from contextlib import contextmanager
import ctypes
from dataclasses import dataclass
import errno
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import random
import ssl
import sys
from threading import BoundedSemaphore
import time
from urllib.parse import quote, urlsplit
from uuid import UUID, uuid4

import requests
from mutagen import MutagenError
from mutagen.id3 import ID3
from urllib3.exceptions import SSLError as Urllib3SSLError

RETRYABLE = {408, 429, 502, 503, 504, 507}
# A GET of an immutable completed artifact can also retry a temporary 500.
# Other API calls do not silently retry arbitrary application errors.
DOWNLOAD_RETRYABLE = RETRYABLE | {500}
DOWNLOAD_MAX_ATTEMPTS = 8
DOWNLOAD_RANGE_BYTES = 512 * 1024
DOWNLOAD_MIN_RANGE_BYTES = 256 * 1024
FINAL_BATCH_SIZE = 10000
FINISH_TIMEOUT_SECONDS = 120
DOWNLOAD_RETRY_INITIAL_SECONDS = 1.0
TRANSIENT_REQUEST_ERRORS = (requests.exceptions.ConnectionError, requests.exceptions.Timeout,
                            requests.exceptions.ChunkedEncodingError, requests.exceptions.ContentDecodingError,
                            ssl.SSLError, Urllib3SSLError, ConnectionResetError)
TLS_ERROR_TYPES = (requests.exceptions.SSLError, ssl.SSLError, Urllib3SSLError)
SHA256 = re.compile(r'[0-9a-f]{64}\Z')
TERMINAL_FAILURES = {'failed', 'needs_review'}
DEFAULT_API = 'https://137.175.22.196:46374'
RETIRED_API = 'https://38.34.175.110:33076'


@dataclass(frozen=True)
class BatchSettings:
    source: Path
    output: Path
    state: Path
    api: str
    token: str
    ca_bundle: Path | None = None
    language: str = 'auto'
    limit: int = 10000
    processing_workers: int = 8
    upload_workers: int = 16
    download_workers: int = 16
    max_inflight: int | None = None
    poll_seconds: float = 3
    job_timeout: float = 86400
    retry_failed: bool = True

    @property
    def active_capacity(self):
        return 3 * self.processing_workers

    @property
    def tracked_limit(self):
        return 5 * self.processing_workers if self.max_inflight is None else self.max_inflight


def log(message):
    print(message, flush=True)


def digest(path):
    with path.open('rb') as handle:
        return hashlib.file_digest(handle, 'sha256').hexdigest()


def sync_directory(path):
    if os.name == 'nt':
        return
    try:
        fd = os.open(path, os.O_DIRECTORY | os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    except OSError as exc:
        if exc.errno not in {errno.EINVAL, errno.ENOTSUP, errno.EOPNOTSUPP, errno.EBADF}:
            raise


def save_json(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_name(f'{path.name}.{uuid4().hex}.tmp')
    try:
        with temp.open('x', encoding='utf-8') as out:
            json.dump(data, out, ensure_ascii=False, indent=2)
            out.flush()
            os.fsync(out.fileno())
        os.replace(temp, path)
        sync_directory(path.parent)
    finally:
        temp.unlink(missing_ok=True)


def read_json(path):
    return json.loads(path.read_text(encoding='utf-8')) if path.is_file() else None


@contextmanager
def batch_lock(state_dir):
    """Prevent two clients from using the same durable manifest/receipts."""
    state_dir.mkdir(parents=True, exist_ok=True)
    with (state_dir / 'client.lock').open('a+b') as file:
        if os.name == 'nt':
            import msvcrt
            if file.tell() == 0:
                file.write(b'0')
                file.flush()
            file.seek(0)
            msvcrt.locking(file.fileno(), msvcrt.LK_NBLCK, 1)
            try:
                yield
            finally:
                file.seek(0)
                msvcrt.locking(file.fileno(), msvcrt.LK_UNLCK, 1)
        else:
            import fcntl
            fcntl.flock(file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            try:
                yield
            finally:
                fcntl.flock(file.fileno(), fcntl.LOCK_UN)


def discover(root, limit=10000):
    root = root.resolve(strict=True)
    if not root.is_dir():
        raise ValueError(f'Input path is not a directory: {root}')
    songs = []
    for parent, dirs, files in os.walk(root, followlinks=False):
        folder = Path(parent)
        dirs[:] = [
            name for name in dirs
            if not (folder / name).is_symlink()
            and not (folder == root and name.casefold() == 'karaoke-output')
        ]
        for name in files:
            candidate = folder / name
            if candidate.suffix.lower() == '.mp3' and candidate.is_file() and not candidate.is_symlink():
                if candidate.resolve(strict=True).is_relative_to(root):
                    songs.append(candidate)
    songs.sort(key=lambda path: (path.relative_to(root).as_posix().casefold(), path.relative_to(root).as_posix()))
    seen = set()
    for path in songs[:limit]:
        relative = path.relative_to(root).as_posix()
        key = str(PurePosixPath(relative).with_suffix('')).casefold()
        if key in seen:
            raise ValueError(f'Case-insensitive output collision: {relative}')
        seen.add(key)
    return songs[:limit]


def manifest(settings):
    path = settings.state / 'manifest.json'
    root = settings.source.resolve(strict=True)
    existing = read_json(path)
    if existing is None:
        selected = [p.relative_to(root).as_posix() for p in discover(root, settings.limit)]
        save_json(path, {'version': 1, 'limit': settings.limit, 'songs': selected})
    else:
        if existing.get('version') != 1 or existing.get('limit') != settings.limit:
            raise ValueError('Batch manifest differs; use a new state folder for a different batch')
        selected = existing['songs']
        if len(selected) > settings.limit or len(set(s.casefold() for s in selected)) != len(selected):
            raise ValueError('Invalid or duplicate paths in batch manifest')
    result = []
    for value in selected:
        relative = PurePosixPath(value)
        if relative.is_absolute() or '..' in relative.parts or relative.suffix.lower() != '.mp3' or '\\' in value:
            raise ValueError(f'Unsafe manifest entry: {value}')
        target = root.joinpath(*relative.parts)
        if not target.resolve().is_relative_to(root):
            raise ValueError(f'Manifest source escaped input root: {value}')
        result.append(target)
    return result


def session(settings):
    result = requests.Session()
    result.headers.update({'Authorization': 'Bearer ' + settings.token, 'Accept-Encoding': 'identity'})
    if settings.ca_bundle is not None:
        result.verify = str(settings.ca_bundle)
    return result


def delay_until(deadline, seconds):
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError('Job deadline reached; rerun to resume')
    time.sleep(min(remaining, seconds))


def retry_after_seconds(response):
    header = response.headers.get('Retry-After', '')
    return min(30, int(header)) if header.isdigit() else 0


def exception_nodes(error):
    """Walk requests/urllib3/socket wrappers without following cycles."""
    pending, seen, nodes = [error], set(), []
    while pending and len(seen) < 64:
        value = pending.pop()
        if value is None or id(value) in seen:
            continue
        seen.add(id(value))
        nodes.append(value)
        if isinstance(value, BaseException):
            pending.extend(value.args)
            pending.extend(getattr(value, attr, None) for attr in
                           ('__cause__', '__context__', 'reason', 'original_error'))
        elif isinstance(value, (tuple, list)):
            pending.extend(value)
    return nodes


def retryable_network_error(error):
    """Distinguish abrupt TLS EOF/reset from certificate and protocol errors.

    Requests often wraps SSL errors within urllib3 MaxRetryError.reason,
    SSLError args, or a ChunkedEncodingError raised by iter_content. Inspect
    the bounded exception chain; never disable verification and never retry
    an unknown TLS failure merely because it is a ConnectionError subclass.
    """
    nodes = exception_nodes(error)
    description = ' '.join(str(node).lower() for node in nodes)
    permanent = (
        'certificate_verify_failed', 'certificate verify failed', 'certificate validation failed',
        'hostname mismatch', "hostname doesn't match", 'hostname does not match', 'ip address mismatch',
        'self-signed certificate', 'unable to get local issuer', 'certificate has expired',
        'certificate not valid for', 'certificate is not valid for', 'unknown ca',
        'wrong version number', 'protocol_version', 'protocol version'
    )
    if any(isinstance(node, ssl.SSLCertVerificationError) for node in nodes) or any(
        marker in description for marker in permanent
    ):
        return False
    tls = any(isinstance(node, TLS_ERROR_TYPES) for node in nodes) or '[ssl:' in description or 'sslerror' in description
    if tls:
        if any(isinstance(node, (ssl.SSLEOFError, ConnectionResetError)) for node in nodes):
            return True
        if any(isinstance(node, OSError) and (
            getattr(node, 'errno', None) in {errno.ECONNRESET, 10054}
            or getattr(node, 'winerror', None) == 10054
        ) for node in nodes):
            return True
        return any(marker in description for marker in (
            'unexpected_eof_while_reading', 'unexpected eof while reading',
            'eof occurred in violation of protocol', 'ssl_error_eof',
            'connection reset by peer', 'connection reset', 'forcibly closed by the remote host',
            'forcibly closed by remote host', 'winerror 10054'
        ))
    return isinstance(error, TRANSIENT_REQUEST_ERRORS)


def jittered_backoff(backoff, retry_after=0):
    # Spread simultaneous workers after a server/proxy outage. Retry-After
    # remains a lower bound and ordinary backoff is capped at 30 seconds.
    return max(retry_after, min(30, random.uniform(0.75, 1.25) * backoff))


def request_retry(call, deadline):
    """Retry explicitly temporary statuses and broken connections for idempotent API work."""
    backoff = 1.0
    while time.monotonic() < deadline:
        retry_after = 0
        try:
            response = call()
            if response.status_code not in RETRYABLE:
                return response
            retry_after = retry_after_seconds(response)
            response.close()
        except TRANSIENT_REQUEST_ERRORS as exc:
            # Uploads and ACKs have durable identity/checksum receipts, so a
            # lost response does not cause duplicate conversion or cleanup.
            if not retryable_network_error(exc):
                raise
        delay_until(deadline, jittered_backoff(backoff, retry_after))
        backoff = min(30, backoff * 2)
    raise TimeoutError('Network or queue deadline reached; rerun to resume')


def verify_receipt(checksum, size):
    if not isinstance(checksum, str) or not SHA256.fullmatch(checksum):
        raise ValueError('Invalid server output checksum')
    if type(size) is not int or size <= 0:
        raise ValueError('Invalid server output size')


def valid_local(path, checksum, size):
    verify_receipt(checksum, size)
    return not path.is_symlink() and path.is_file() and path.stat().st_size == size and digest(path) == checksum


def exclusive_publish(part, target):
    """Same-directory publication must never replace a preexisting destination."""
    if os.name == 'nt':
        os.rename(part, target)  # Windows rename rejects existing targets.
        return
    try:
        os.link(part, target)
    except OSError as exc:
        if exc.errno not in {errno.ENOTSUP, errno.EOPNOTSUPP, errno.EPERM, errno.EXDEV, errno.ENOSYS}:
            raise
        # Docker Desktop bind mounts can lack hard links. Use the kernel's
        # RENAME_NOREPLACE operation when supported; fail safely otherwise.
        if not sys.platform.startswith('linux'):
            raise
        libc = ctypes.CDLL(None, use_errno=True)
        rename = getattr(libc, 'renameat2', None)
        if rename is None:
            raise
        rename.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint]
        rename.restype = ctypes.c_int
        if rename(-100, os.fsencode(part), -100, os.fsencode(target), 1) != 0:
            code = ctypes.get_errno()
            raise OSError(code, os.strerror(code), str(target))


class TemporaryDownloadHTTP(RuntimeError):
    def __init__(self, status):
        self.status = status
        super().__init__(f'temporary output HTTP {status}')


def download_verified(sess, url, target, checksum, size, deadline):
    """Keep a receipt-bound partial; bounded ranges tolerate repeated stream loss."""
    verify_receipt(checksum, size)
    identity = hashlib.sha256(json.dumps([url, checksum, size]).encode()).hexdigest()
    part = target.with_name(f'.karaoke-{identity}.part')
    backoff = DOWNLOAD_RETRY_INITIAL_SECONDS
    chunk_bytes = DOWNLOAD_RANGE_BYTES
    failures = 0
    high_water = 0
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError('Output download deadline reached; pending receipt retained')
        if part.is_symlink() or (part.exists() and not part.is_file()):
            raise ValueError('Unsafe partial download path')
        offset = part.stat().st_size if part.exists() else 0
        if offset > size:
            part.unlink()
            offset = 0
        high_water = max(high_water, offset)
        if offset == size:
            if valid_local(part, checksum, size):
                exclusive_publish(part, target)
                part.unlink(missing_ok=True)
                sync_directory(target.parent)
                return
            part.unlink()
            raise ValueError('Output SHA256 or size mismatch; no acknowledgement sent')
        end = min(offset + chunk_bytes, size) - 1
        retry_after = 0
        last_error = None
        try:
            timeout = (min(30, remaining), min(300, remaining))
            with sess.get(url, stream=True, timeout=timeout, headers={
                'Range': f'bytes={offset}-{end}', 'Accept-Encoding': 'identity'
            }) as response:
                if response.status_code in DOWNLOAD_RETRYABLE:
                    retry_after = retry_after_seconds(response)
                    raise TemporaryDownloadHTTP(response.status_code)
                response.raise_for_status()
                if response.headers.get('X-Output-SHA256', checksum) != checksum:
                    raise ValueError('Server output checksum header differs from receipt')
                if response.headers.get('Content-Encoding', 'identity').lower() != 'identity':
                    raise ValueError('Unexpected output content encoding')
                if response.status_code == 206:
                    if response.headers.get('X-Output-SHA256') != checksum:
                        raise ValueError('Server output range missing matching SHA256 header')
                    expected = f'bytes {offset}-{end}/{size}'
                    if response.headers.get('Content-Range') != expected:
                        raise ValueError('Server output Content-Range differs from requested immutable artifact')
                    count = offset
                    mode = 'ab' if offset else 'wb'
                    expected_end = end + 1
                    if response.headers.get('Content-Length') != str(expected_end - offset):
                        raise ValueError('Server output range length differs from requested immutable artifact')
                elif response.status_code == 200:
                    # Legacy server ignores Range. Never append a full response.
                    count = 0
                    mode = 'wb'
                    expected_end = size
                    content_length = response.headers.get('Content-Length')
                    if content_length is not None and content_length != str(size):
                        raise ValueError('Server output content length differs from declared size')
                else:
                    raise ValueError(f'Unexpected output response HTTP {response.status_code}')
                with part.open(mode) as out:
                    try:
                        for chunk in response.iter_content(32 * 1024):
                            if time.monotonic() >= deadline:
                                raise TimeoutError('Output download timed out')
                            if not chunk:
                                continue
                            count += len(chunk)
                            if count > expected_end:
                                raise ValueError('Server output exceeds requested byte range')
                            out.write(chunk)
                    finally:
                        out.flush()
                        os.fsync(out.fileno())
                        sync_directory(target.parent)
            if count != expected_end:
                raise requests.exceptions.ChunkedEncodingError('Incomplete output response')
            # A completed short range is normal, not a failed attempt.
            failures = 0
            backoff = DOWNLOAD_RETRY_INITIAL_SECONDS
            continue
        except TemporaryDownloadHTTP as exc:
            last_error = exc
        except TRANSIENT_REQUEST_ERRORS as exc:
            if not retryable_network_error(exc):
                raise
            last_error = exc

        if part.exists() and part.stat().st_size == 0:
            part.unlink()
        retained = part.stat().st_size if part.exists() else 0
        # Legacy 200 responses restart from zero, so measure progress against
        # the high-water mark, not bytes sent on this particular request.
        if retained > high_water:
            high_water = retained
            failures = 0
            backoff = DOWNLOAD_RETRY_INITIAL_SECONDS
        else:
            failures += 1
        if retained == size:
            continue  # All bytes arrived despite the stream ending abruptly.
        if failures >= DOWNLOAD_MAX_ATTEMPTS:
            raise RuntimeError(
                f'Output download still interrupted after {failures} consecutive no-progress attempts; '
                'pending receipt and partial retained; rerun to resume'
            ) from last_error
        chunk_bytes = max(DOWNLOAD_MIN_RANGE_BYTES, chunk_bytes // 2)
        detail = f'HTTP {last_error.status}' if isinstance(last_error, TemporaryDownloadHTTP) else type(last_error).__name__
        label = 'DOWNLOAD RESUME' if failures == 0 else f'DOWNLOAD RETRY {failures}/{DOWNLOAD_MAX_ATTEMPTS - 1} no-progress'
        log(f'[{label}] {target.name}: {detail}; retained {retained}/{size} bytes; '
            f'next range up to {chunk_bytes} bytes')
        delay_until(deadline, jittered_backoff(backoff, retry_after))
        backoff = min(30, backoff * 2)


def mp3_metadata_headers(source):
    """Read only existing ID3v1/v2 tags; send safe optional UTF-8 headers."""
    try:
        tags = ID3(source, load_v1=True)
    except (MutagenError, OSError, ValueError):
        # Missing or malformed tags must not prevent conversion; the server
        # still has its own metadata extraction and missing-tag fallback.
        return {}

    def text(frame, multiple=False):
        values = []
        for value in getattr(frame, 'text', []):
            if not isinstance(value, str):
                continue
            # Normalize line separators and remove control characters; keep
            # all ordinary Unicode characters, accents and punctuation.
            value = ''.join(' ' if ord(ch) < 32 or 127 <= ord(ch) < 160 else ch
                            for ch in value).strip()
            if value:
                values.append(value)
        if not values:
            return None
        return ('; '.join(values) if multiple else values[0])[:256]

    def custom(names, multiple=False):
        for name in names:
            for frame in tags.getall('TXXX'):
                if frame.desc.strip().casefold() == name:
                    result = text(frame, multiple)
                    if result:
                        return result
        return None

    title = text(tags.get('TIT2')) or custom(('title', 'tracktitle', 'track title', 'songtitle', 'song title'))
    artist = (text(tags.get('TPE1'), True)
              or custom(('artist', 'artists', 'performer'), True)
              or text(tags.get('TPE2'), True)
              or custom(('albumartist', 'album artist'), True))
    headers = {}
    if title:
        headers['X-Karaoke-Title'] = quote(title, safe='')
    if artist:
        headers['X-Karaoke-Artist'] = quote(artist, safe='')
    return headers


def checked_id(value):
    if not isinstance(value, str):
        raise ValueError('Missing server job ID')
    return str(UUID(value))


def request_key(state):
    return hashlib.sha256(json.dumps({'identity': state['identity'], 'attempt': state['attempt']},
                                    sort_keys=True, ensure_ascii=False).encode()).hexdigest()


def same_media_identity(previous, current):
    """Endpoint is transport identity, not the identity of verified local media."""
    if not isinstance(previous, dict) or not isinstance(previous.get('api'), str):
        return False
    return all(previous.get(key) == current.get(key) for key in
               ('relative_source', 'input_sha256', 'size', 'source_type', 'language'))


def archive_receipt(receipt_path, state, reason):
    """Keep a durable audit record before replacing an old server identity."""
    record = {'reason': reason, 'receipt': state}
    key = hashlib.sha256(json.dumps(record, sort_keys=True, ensure_ascii=False).encode()).hexdigest()
    archive = receipt_path.parent / 'history' / receipt_path.stem / (key + '.json')
    if not archive.exists():
        save_json(archive, {**record, 'archived_at_unix': time.time()})


@dataclass(frozen=True)
class VerifiedLocalUnconfirmed:
    """Local video is valid, but an old/missing remote cleanup cannot be confirmed."""
    reason: str


@dataclass(frozen=True)
class SkippedSong:
    """Server classified this song as unconvertible; not an infrastructure failure."""
    reason: str


def skip_reason(value):
    if value is None or value == '':
        return 'Server declined conversion for this MP3'
    return ' '.join(str(value).split())[:1000]


@dataclass
class Delivery:
    source: Path
    target: Path
    receipt_path: Path
    receipt: dict
    deadline: float


def prepare_upload(source, settings, resume_only=False):
    """The only function permitted to send an MP3 upload; runs in the configured upload thread pool."""
    root = settings.source.resolve(strict=True)
    if source.is_symlink() or not source.is_file() or not source.resolve(strict=True).is_relative_to(root):
        raise ValueError('Input file disappeared or is not a normal MP3')
    relative = source.relative_to(root)
    target = settings.output.joinpath(*relative.parent.parts) / (source.stem + '_Karaoke.mp4')
    output_root = settings.output.resolve(strict=True)
    parent = output_root
    for part in relative.parent.parts:
        folder = parent / part
        if folder.is_symlink():
            raise ValueError('Output directory is a symbolic link')
        folder.mkdir(exist_ok=True)
        parent = folder.resolve(strict=True)
        if not parent.is_relative_to(output_root):
            raise ValueError('Output directory escaped its destination')
    if target.is_symlink():
        raise ValueError('Output is a symbolic link')
    identity = {'relative_source': relative.as_posix(), 'input_sha256': digest(source),
                'size': source.stat().st_size, 'api': settings.api, 'source_type': 'mp3', 'language': settings.language}
    if identity['size'] <= 0:
        raise ValueError('Input file is empty')
    key = hashlib.sha256(relative.as_posix().casefold().encode()).hexdigest()
    receipt_path = settings.state / 'receipts' / (key + '.json')
    state = read_json(receipt_path)
    deadline = time.monotonic() + settings.job_timeout
    if target.exists():
        if not state or not same_media_identity(state.get('identity'), identity) or not state.get('output_sha256') or not valid_local(
            target, state['output_sha256'], state.get('output_size')
        ):
            raise FileExistsError(f'Refusing to overwrite existing unverified video: {target}')
        if state.get('cleanup_complete') is True:
            log(f'[SKIP: VERIFIED] {relative}')
            return None
        if state['identity']['api'] != settings.api:
            # Preserve the old receipt and verified output verbatim. Never send
            # an old UUID or a former server ACK to the replacement endpoint.
            log(f'[SKIP: VERIFIED LOCAL; prior server cleanup unconfirmed] {relative}')
            return VerifiedLocalUnconfirmed('prior server endpoint')
        state['status'] = 'saved'
        save_json(receipt_path, state)
        return Delivery(source, target, receipt_path, state, deadline)
    if state and state.get('identity') != identity:
        if same_media_identity(state.get('identity'), identity):
            # Same original input, new server. Archive the entire prior
            # receipt before a new endpoint-specific idempotency key is saved.
            archive_receipt(receipt_path, state, 'server_endpoint_changed')
            previous_attempt = int(state.get('attempt', 0))
            state = {'identity': identity, 'attempt': previous_attempt + 1, 'status': 'new'}
            log(f'[MIGRATE: NO VERIFIED LOCAL OUTPUT] {relative}')
        else:
            if state.get('job_id') and state.get('status') not in TERMINAL_FAILURES | {'skipped'} and not state.get('cleanup_complete'):
                raise ValueError('Input or conversion settings changed while a prior job exists; retain old receipt')
            archive_receipt(receipt_path, state, 'media_or_conversion_identity_changed')
            state = None
    if state is None:
        state = {'identity': identity, 'attempt': 0, 'status': 'new'}
    elif state.get('status') == 'skipped':
        reason = skip_reason(state.get('skip_reason'))
        log(f'[SKIPPED] {relative}: {reason} (previously recorded)')
        return SkippedSong(reason)
    elif state.get('status') in TERMINAL_FAILURES:
        if not settings.retry_failed:
            raise RuntimeError(f'Prior job requires retry: {state.get("error")}')
        state = {'identity': identity, 'attempt': int(state.get('attempt', 0)) + 1, 'status': 'new'}
    elif state.get('cleanup_complete') or state.get('status') in {'delivered', 'cleanup_pending'}:
        # A previously acknowledged video was removed locally; explicitly
        # create a new request rather than referencing a deleted artifact.
        state = {'identity': identity, 'attempt': int(state.get('attempt', 0)) + 1, 'status': 'new'}
    elif state.get('job_id'):
        checked_id(state['job_id'])
        return Delivery(source, target, receipt_path, state, deadline)
    if resume_only:
        raise ResubmitRequired('Existing receipt no longer identifies a pending job; reserve a new active slot first')
    key = request_key(state)
    state['request_key'] = key
    save_json(receipt_path, state)
    metadata_headers = mp3_metadata_headers(source)
    with session(settings) as sess:
        def submit():
            with source.open('rb') as body:
                return sess.post(settings.api + '/v1/jobs/upload', data=body, headers={
                    'Content-Type': 'application/octet-stream', 'Content-Length': str(identity['size']),
                    'X-Filename': quote(source.name, safe=''), 'X-Input-SHA256': identity['input_sha256'],
                    'Idempotency-Key': key, 'X-Source-Type': 'mp3', 'X-Language': settings.language,
                    **metadata_headers,
                }, timeout=(30, 3600))
        with request_retry(submit, deadline) as response:
            response.raise_for_status()
            answer = response.json()
        state['job_id'] = checked_id(answer['job_id'])
        state['status'] = 'submitted'
        save_json(receipt_path, state)
    log(f'[UPLOADED] {relative}')
    return Delivery(source, target, receipt_path, state, deadline)


class ResubmitRequired(Exception): pass


def acknowledge(sess, job_url, delivery):
    state = delivery.receipt
    checksum, size = state['output_sha256'], state['output_size']
    if not valid_local(delivery.target, checksum, size):
        raise ValueError('Local output cannot be verified; will not acknowledge')
    with request_retry(lambda: sess.post(job_url + '/ack', json={
        'output_sha256': checksum, 'output_size': size}, timeout=(30, 300)), delivery.deadline) as response:
        if response.status_code == 404:
            log(f'[SAVED LOCAL; missing server ACK record] {delivery.target}')
            return VerifiedLocalUnconfirmed('server job no longer exists')
        response.raise_for_status()
        result = response.json()
    if result.get('status') != 'delivered' or result.get('cleanup_complete') is not True:
        raise RuntimeError('Output saved, but server cleanup not confirmed; rerun to resume')
    if result.get('output_sha256', checksum) != checksum or result.get('output_size', size) != size:
        raise ValueError('Server echoed a different delivery receipt')
    state.update(status='saved', cleanup_complete=True)
    save_json(delivery.receipt_path, state)
    log(f'[SAVED + GPU CLEANED] {delivery.target}')


def monitor(delivery, settings):
    """Poll until remote conversion completes, releasing its active reservation before transfer."""
    state = delivery.receipt
    job_url = settings.api + '/v1/jobs/' + checked_id(state['job_id'])
    with session(settings) as sess:
        if delivery.target.is_file():
            return delivery
        last = None
        while time.monotonic() < delivery.deadline:
            with request_retry(lambda: sess.get(job_url, timeout=(30, 60)), delivery.deadline) as response:
                if response.status_code == 404:
                    archive_receipt(delivery.receipt_path, state, 'server_job_404')
                    for field in ('job_id', 'output_sha256', 'output_size', 'review_required', 'cleanup_complete', 'error'):
                        state.pop(field, None)
                    state['status'] = 'new'
                    save_json(delivery.receipt_path, state)
                    raise ResubmitRequired('Missing remote job; resubmit using the same request key')
                response.raise_for_status()
                job = response.json()
            status = job['status']
            if job.get('input_sha256') != state['identity']['input_sha256']:
                raise ValueError('Server job checksum differs from the input')
            if job.get('source_type', 'mp3') != 'mp3' or job.get('language', settings.language) != settings.language:
                raise ValueError('Server job settings differ from the MP3 request')
            if status == 'skipped':
                reason = skip_reason(job.get('reason') or job.get('skip_reason') or job.get('error'))
                state.update(status='skipped', skip_reason=reason)
                for field in ('output_sha256', 'output_size', 'review_required', 'cleanup_complete', 'error'):
                    state.pop(field, None)
                save_json(delivery.receipt_path, state)
                log(f'[SKIPPED] {delivery.source.name}: {reason}')
                return SkippedSong(reason)
            if status in TERMINAL_FAILURES:
                state.update(status=status, error=job.get('error'))
                save_json(delivery.receipt_path, state)
                raise RuntimeError(f'Server {status}: {job.get("error")}')
            if status in {'delivered', 'cleanup_pending'}:
                state['status'] = status
                save_json(delivery.receipt_path, state)
                raise ResubmitRequired('Previously acknowledged output no longer exists locally')
            if status == 'completed':
                verify_receipt(job.get('output_sha256'), job.get('output_size'))
                state.update(status='downloading', output_sha256=job['output_sha256'],
                             output_size=job['output_size'], review_required=job.get('review_required', True))
                # Persist checksum before publication, so a lost client ACK
                # or crash after local save needs no new server conversion.
                save_json(delivery.receipt_path, state)
                return delivery
            if status not in {'uploading', 'queued', 'processing'}:
                raise RuntimeError(f'Unknown server status: {status!r}')
            if last != status:
                log(f'[{status.upper()}] {delivery.source.name}')
                last = status
            delay_until(delivery.deadline, settings.poll_seconds)
    raise TimeoutError(f'Job did not finish before deadline: {delivery.source.name}')


def transfer(delivery, settings, download_slots):
    """Download with the configured independent slots; ACK does not reserve a transfer slot."""
    state = delivery.receipt
    job_url = settings.api + '/v1/jobs/' + checked_id(state['job_id'])
    # A completed result may have spent time waiting on downloads. Start a
    # separate bounded transfer deadline without changing the conversion deadline.
    delivery.deadline = time.monotonic() + settings.job_timeout
    with session(settings) as sess:
        if not delivery.target.is_file():
            remaining = delivery.deadline - time.monotonic()
            if remaining <= 0 or not download_slots.acquire(timeout=remaining):
                raise TimeoutError('Timed out waiting for a free download slot; rerun to resume')
            try:
                download_verified(sess, job_url + '/output', delivery.target, state['output_sha256'],
                                  state['output_size'], delivery.deadline)
            finally:
                download_slots.release()
            state['status'] = 'saved'
            save_json(delivery.receipt_path, state)
        receipt_result = acknowledge(sess, job_url, delivery)
        return receipt_result if isinstance(receipt_result, VerifiedLocalUnconfirmed) else True


def validate(settings):
    parts = urlsplit(settings.api)
    if parts.scheme not in {'http','https'} or not parts.hostname or parts.username or parts.password or parts.query or parts.fragment:
        raise ValueError('Invalid API URL')
    if parts.scheme == 'http' and parts.hostname not in {'127.0.0.1', 'localhost', '::1'}:
        raise ValueError('A remote API must use HTTPS and a trusted CA certificate')
    if not settings.token:
        raise ValueError('Missing API token')
    if settings.ca_bundle and not settings.ca_bundle.is_file():
        raise ValueError('CA certificate not found')
    if not re.fullmatch(r'auto|[a-z]{2,3}', settings.language):
        raise ValueError('Invalid language code; use auto, da, en, etc.')
    if not (1 <= settings.limit <= 10000 and 1 <= settings.processing_workers <= 16
            and 1 <= settings.upload_workers <= 2 * settings.processing_workers
            and 1 <= settings.download_workers <= 2 * settings.processing_workers
            and settings.active_capacity <= settings.tracked_limit <= 5 * settings.processing_workers
            and settings.poll_seconds > 0 and settings.job_timeout > 0):
        raise ValueError('Invalid concurrency or limit: use up to 2 upload/download workers per conversion worker, '
                         'and an automatic or compatible tracked window of 3ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â‚¬Å¡Ã‚Â¬ÃƒÂ¢Ã¢â€šÂ¬Ã…â€œ5 times the conversion worker count')


def health_status(settings):
    with session(settings) as sess, request_retry(
        lambda: sess.get(settings.api + '/health', timeout=(15, 30)),
        time.monotonic() + min(settings.job_timeout, 300)
    ) as response:
        response.raise_for_status()
        health = response.json()
    if health.get('accepting_uploads') is False:
        raise RuntimeError('Karaoke API is not accepting uploads (preparation hold); rerun after activation')
    if health.get('status') != 'ok' or health.get('conversion_workers') != settings.processing_workers:
        raise RuntimeError(f'Expected a healthy karaoke API with {settings.processing_workers} conversion workers; no MP3s uploaded')
    if health.get('max_active_jobs') != settings.active_capacity:
        raise RuntimeError(f'Expected server capacity of exactly {settings.active_capacity} active jobs; no new MP3s uploaded')
    if 'upload_workers' in health and health['upload_workers'] != settings.upload_workers:
        raise RuntimeError(f'Expected server capacity of exactly {settings.upload_workers} upload workers; no new MP3s uploaded')
    return health


def server_active_count(health):
    fields = [health.get(key) for key in ('uploading', 'queued', 'processing')]
    if all(type(value) is int and value >= 0 for value in fields):
        return sum(fields)
    return None


def split_resume_jobs(jobs, settings):
    """Prioritize outstanding existing IDs, including legacy windows above the configured cap.

    A resume-only task can never POST a new job. The scheduler can therefore
    monitor a grandfathered remote queue without reserving new capacity.
    """
    resume, fresh = deque(), deque()
    root = settings.source.resolve(strict=True)
    for source in jobs:
        relative = source.relative_to(root).as_posix()
        key = hashlib.sha256(relative.casefold().encode()).hexdigest()
        receipt = read_json(settings.state / 'receipts' / (key + '.json'))
        if (receipt and receipt.get('job_id') and not receipt.get('cleanup_complete')
                and receipt.get('identity', {}).get('api') == settings.api
                and receipt.get('status') not in TERMINAL_FAILURES | {'delivered', 'cleanup_pending', 'skipped'}):
            resume.append(source)
        else:
            fresh.append(source)
    return resume, fresh


def finish_proof(jobs, settings):
    """Reverify the exact manifest before authorizing a scoped GPU stop."""
    if len(jobs) != FINAL_BATCH_SIZE:
        raise ValueError(f'Finish requires exactly {FINAL_BATCH_SIZE} selected songs')
    root = settings.source.resolve(strict=True)
    output_root = settings.output.resolve(strict=True)
    job_ids, seen_paths, seen_ids = [], set(), set()
    delivered = skipped = 0
    for source in jobs:
        if source.is_symlink() or not source.is_file() or not source.resolve(strict=True).is_relative_to(root):
            raise ValueError(f'Manifest source no longer valid: {source}')
        relative = source.relative_to(root)
        rel = relative.as_posix()
        key = rel.casefold()
        if key in seen_paths:
            raise ValueError(f'Duplicate selected source: {rel}')
        seen_paths.add(key)
        receipt_path = settings.state / 'receipts' / (hashlib.sha256(key.encode()).hexdigest() + '.json')
        receipt = read_json(receipt_path)
        if not isinstance(receipt, dict):
            raise ValueError(f'Missing durable receipt: {rel}')
        identity = {'relative_source': rel, 'input_sha256': digest(source), 'size': source.stat().st_size,
                    'api': settings.api, 'source_type': 'mp3', 'language': settings.language}
        if receipt.get('identity') != identity:
            raise ValueError(f'Source/settings/server differ from receipt: {rel}')
        job_id = checked_id(receipt.get('job_id'))
        if job_id in seen_ids:
            raise ValueError(f'Duplicate server job ID: {rel}')
        seen_ids.add(job_id)
        target = settings.output.joinpath(*relative.parent.parts) / (source.stem + '_Karaoke.mp4')
        if target.is_symlink() or not target.resolve().is_relative_to(output_root):
            raise ValueError(f'Unsafe output path: {rel}')
        if receipt.get('status') == 'skipped':
            reason = receipt.get('skip_reason')
            if not isinstance(reason, str) or not reason.strip() or target.exists():
                raise ValueError(f'No explicit skip receipt or unexpected existing output: {rel}')
            skipped += 1
        elif receipt.get('status') in {'saved', 'delivered'} and receipt.get('cleanup_complete') is True:
            if not valid_local(target, receipt.get('output_sha256'), receipt.get('output_size')):
                raise ValueError(f'Verified output missing or size/SHA256 changed: {rel}')
            delivered += 1
        else:
            raise ValueError(f'Unfinished job or cleanup not confirmed: {rel}')
        job_ids.append(job_id)
    if len(job_ids) != FINAL_BATCH_SIZE or delivered + skipped != FINAL_BATCH_SIZE:
        raise ValueError('Finish proof did not cover the exact selected batch')
    return job_ids, delivered, skipped


def valid_finish_acceptance(answer, delivered, skipped):
    return (isinstance(answer, dict) and answer.get('status') == 'stopping'
            and answer.get('finish_accepted') is True
            and type(answer.get('job_count')) is int and answer['job_count'] == FINAL_BATCH_SIZE
            and type(answer.get('delivered')) is int and answer['delivered'] == delivered
            and type(answer.get('skipped')) is int and answer['skipped'] == skipped)


def finalize_batch(jobs, settings):
    """Send one durable, idempotent finish intent; never infer actual GPU stop."""
    path = settings.state / 'batch-finish.json'
    log(f'[BATCH FINISH VERIFY] Checking {len(jobs)} manifest receipts and all successful local MP4 SHA256 hashes')
    try:
        job_ids, delivered, skipped = finish_proof(jobs, settings)
        journal = read_json(path)
    except (OSError, ValueError, TypeError, KeyError) as exc:
        message = str(exc)
        log(f'[BATCH FINISH BLOCKED] {message}; no stop request sent')
        return {'status': 'blocked', 'reason': message}, 2

    proof_key = hashlib.sha256(json.dumps(job_ids, separators=(',', ':')).encode()).hexdigest()
    proof_counts = {'job_count': len(job_ids), 'delivered': delivered, 'skipped': skipped}
    if journal is not None:
        if (not isinstance(journal, dict) or journal.get('version') != 1 or journal.get('api') != settings.api
                or journal.get('job_ids') != job_ids or journal.get('id_sha256') != proof_key
                or journal.get('status') not in {'pending', 'rejected', 'accepted'}):
            log('[BATCH FINISH BLOCKED] Prior stop intent differs from current local proof; no stop request sent')
            return {'status': 'blocked', 'reason': 'Prior finish journal differs from current proof'}, 2
        if journal.get('status') == 'accepted':
            if not valid_finish_acceptance(journal.get('server_receipt'), delivered, skipped):
                log('[BATCH FINISH BLOCKED] Prior acceptance receipt is invalid; no stop request sent')
                return {'status': 'blocked', 'reason': 'Prior finish acceptance is invalid'}, 2
            log('[BATCH FINISH ACCEPTED] Server previously accepted the GPU stop; no new upload or stop request')
            return {'status': 'accepted', **proof_counts}, 0

    # Record the complete request before making a consequential request.
    # If the response is lost as the GPU shuts down, the same request can be
    # submitted again without uploading any MP3 or acknowledging files again.
    intent = {'version': 1, 'api': settings.api, 'job_ids': job_ids, 'id_sha256': proof_key,
              **proof_counts, 'status': 'pending', 'updated_at_unix': time.time()}
    try:
        save_json(path, intent)
    except OSError as exc:
        log(f'[BATCH FINISH BLOCKED] Could not durably record stop intent: {exc}; no stop request sent')
        return {'status': 'blocked', 'reason': 'Could not persist stop intent'}, 2
    log(f'[BATCH FINISH REQUEST] {delivered} verified and cleaned + {skipped} skipped = {len(job_ids)} songs')
    deadline = time.monotonic() + min(settings.job_timeout, FINISH_TIMEOUT_SECONDS)
    outcome = 'pending'
    detail = 'Server response not yet confirmed'
    try:
        with session(settings) as sess:
            def post_finish():
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError('GPU stop acknowledgement deadline reached')
                return sess.post(settings.api + '/v1/batches/finish', json={'job_ids': job_ids},
                                 timeout=(min(15, remaining), min(30, remaining)), allow_redirects=False)
            with request_retry(post_finish, deadline) as response:
                if response.status_code not in {200, 202}:
                    outcome = 'rejected' if 400 <= response.status_code < 500 else 'pending'
                    detail = f'Server returned HTTP {response.status_code}'
                else:
                    answer = response.json()
                    if valid_finish_acceptance(answer, delivered, skipped):
                        outcome = 'accepted'
                        intent['server_receipt'] = answer
                        detail = 'Scoped GPU stop accepted'
                    else:
                        detail = 'Server acceptance fields or terminal counts did not match'
    except (requests.RequestException, TimeoutError, ValueError) as exc:
        detail = f'{type(exc).__name__}: {exc}'

    intent.update(status=outcome, detail=detail, updated_at_unix=time.time())
    try:
        save_json(path, intent)
    except OSError as exc:
        # A durable pending intent was already written. Do not claim success
        # if the acceptance receipt could not be persisted.
        log(f'[BATCH FINISH PENDING] Could not save confirmation: {exc}. Verified local files remain safe.')
        return {'status': 'pending', 'reason': 'Could not persist stop confirmation', **proof_counts}, 2

    if outcome == 'accepted':
        log('[BATCH FINISH ACCEPTED] Server accepted scoped GPU stop; local videos are verified and preserved')
        return {'status': 'accepted', **proof_counts}, 0
    log(f'[BATCH FINISH {outcome.upper()}] {detail}. All verified local videos remain safe; rerun to retry only finalization.')
    return {'status': outcome, 'reason': detail, **proof_counts}, 2


def resume_finalization(jobs, settings):
    """An existing finish journal blocks new work; only reverify/retry stop."""
    result, exit_code = finalize_batch(jobs, settings)
    path = settings.state / 'last-summary.json'
    summary = read_json(path) or {'selected': len(jobs)}
    if result['status'] in {'accepted', 'pending', 'rejected'}:
        summary.update(selected=len(jobs), delivered_and_cleaned=result['delivered'],
                       verified_local_cleanup_unconfirmed=0, completed_locally=result['delivered'],
                       skipped=result['skipped'], failed=0)
    summary['batch_finish'] = result
    save_json(path, summary)
    return exit_code



def run_batch(settings):
    validate(settings)
    with batch_lock(settings.state):
        settings.output.mkdir(parents=True, exist_ok=True)
        jobs = manifest(settings)
        if (settings.state / 'batch-finish.json').exists():
            return resume_finalization(jobs, settings)
        if not jobs:
            log('[BATCH] No MP3 input files found')
            return 0
        health = health_status(settings)
        resume, fresh = split_resume_jobs(jobs, settings)
        log(f'[BATCH] {len(jobs)} MP3s; {settings.upload_workers} upload slots; {settings.download_workers} download slots; '
            f'{settings.tracked_limit} total tracked; rolling {settings.active_capacity} active '
            f'({settings.processing_workers} processing + up to {2 * settings.processing_workers} queued/uploading); '
            f'{len(resume)} known pending receipts')
        retries = {}
        uploads = {}
        monitors = {}
        transfers = {}
        success = failed = local_unconfirmed = skipped = 0
        upload_slots = settings.upload_workers
        download_slots = BoundedSemaphore(settings.download_workers)
        admission_deadline = time.monotonic() + settings.job_timeout

        # Upload, monitor, and transfer are independent. A monitor future
        # completes at the server's completed status (before download/ACK),
        # immediately freeing the active slot and waking the coordinator.
        with ThreadPoolExecutor(max_workers=upload_slots, thread_name_prefix='upload') as up, \
             ThreadPoolExecutor(max_workers=settings.tracked_limit, thread_name_prefix='monitor') as polling, \
             ThreadPoolExecutor(max_workers=settings.tracked_limit, thread_name_prefix='delivery') as down:
            while True:
                tracked = len(uploads) + len(monitors) + len(transfers)
                # Known remote IDs already exist. They are admitted first,
                # even if a legacy batch had more than the configured active limit. No upload can
                # be sent by these resume-only tasks.
                while resume and len(uploads) < upload_slots and tracked < settings.tracked_limit:
                    source = resume.popleft()
                    uploads[up.submit(prepare_upload, source, settings, True)] = source
                    tracked += 1
                if not resume and fresh and len(uploads) < upload_slots and tracked < settings.tracked_limit:
                    local_active = len(uploads) + len(monitors)
                    available = min(settings.active_capacity - local_active, upload_slots - len(uploads),
                                    settings.tracked_limit - tracked)
                    if available > 0:
                        # Count pending upload futures conservatively in
                        # addition to the remote count: a request may still
                        # be hashing/connecting and not yet reserved remotely.
                        health = health_status(settings)
                        remote_active = server_active_count(health)
                        if remote_active is not None:
                            available = min(available, settings.active_capacity - remote_active - len(uploads))
                        for _ in range(max(0, available)):
                            if not fresh:
                                break
                            source = fresh.popleft()
                            uploads[up.submit(prepare_upload, source, settings)] = source
                running = set(uploads) | set(monitors) | set(transfers)
                if not running:
                    if not resume and not fresh:
                        break
                    # An existing remote queue held all active slots. Wait for
                    # capacity, not repeated 429 responses from upload calls.
                    delay_until(admission_deadline, max(1, settings.poll_seconds))
                    continue
                finished, _ = wait(running, return_when=FIRST_COMPLETED)
                for future in finished:
                    if future in uploads:
                        stage, source = 'upload', uploads.pop(future)
                    elif future in monitors:
                        stage, source = 'monitor', monitors.pop(future)
                    else:
                        stage, source = 'transfer', transfers.pop(future)
                    try:
                        result = future.result()
                        if stage == 'upload' and isinstance(result, Delivery):
                            monitors[polling.submit(monitor, result, settings)] = source
                        elif stage == 'monitor' and isinstance(result, Delivery):
                            transfers[down.submit(transfer, result, settings, download_slots)] = source
                        elif isinstance(result, VerifiedLocalUnconfirmed):
                            local_unconfirmed += 1
                        elif isinstance(result, SkippedSong):
                            skipped += 1
                        else:
                            success += 1
                    except ResubmitRequired as exc:
                        attempts = retries.get(source, 0)
                        if attempts < 2:
                            retries[source] = attempts + 1
                            fresh.appendleft(source)
                            log(f'[REQUEUE] {source.name}: {exc}')
                        else:
                            failed += 1
                            log(f'[FAILED] {source}: {exc}')
                    except Exception as exc:
                        failed += 1
                        log(f'[FAILED] {source}: {type(exc).__name__}: {exc}')
                admission_deadline = time.monotonic() + settings.job_timeout
        summary = {'selected': len(jobs), 'delivered_and_cleaned': success,
                   'verified_local_cleanup_unconfirmed': local_unconfirmed,
                   'completed_locally': success + local_unconfirmed, 'skipped': skipped, 'failed': failed,
                   'completed_at_unix': time.time()}
        save_json(settings.state / 'last-summary.json', summary)
        log(f'[DONE] {success + local_unconfirmed}/{len(jobs)} verified local videos; {success} GPU cleanup receipts; '
            f'{local_unconfirmed} old/missing cleanup receipts; {skipped} skipped; {failed} unfinished')
        if len(jobs) != FINAL_BATCH_SIZE:
            summary['batch_finish'] = {'status': 'not_applicable', 'reason': f'Expected exactly {FINAL_BATCH_SIZE} selected songs'}
            exit_code = 1 if failed else 0
        elif failed or local_unconfirmed or success + skipped != FINAL_BATCH_SIZE:
            reason = 'Unresolved song failures or local videos with unconfirmed GPU cleanup'
            summary['batch_finish'] = {'status': 'blocked', 'reason': reason}
            log(f'[BATCH FINISH BLOCKED] {reason}; no stop request sent')
            exit_code = 1 if failed else 2
        else:
            summary['batch_finish'], exit_code = finalize_batch(jobs, settings)
        save_json(settings.state / 'last-summary.json', summary)
        return exit_code

def parse_inflight(value):
    if str(value).strip().lower() in {'', 'auto'}:
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        raise argparse.ArgumentTypeError('Use auto or a compatible integer tracked-window size')


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--source', type=Path, default=Path(os.environ.get('KARAOKE_INPUT_DIR', '/input')))
    p.add_argument('--output', type=Path, default=Path(os.environ.get('KARAOKE_OUTPUT_DIR', '/output')))
    p.add_argument('--state', type=Path, default=Path(os.environ.get('KARAOKE_STATE_DIR', '/state')))
    p.add_argument('--api', default=os.environ.get('API_URL', DEFAULT_API))
    p.add_argument('--token-file', type=Path, default=Path(os.environ.get('TOKEN_FILE', '/credentials/token.txt')))
    p.add_argument('--ca-bundle', type=Path, default=Path(os.environ.get('CA_BUNDLE', '/credentials/ca.pem')))
    p.add_argument('--language', default=os.environ.get('KARAOKE_LANGUAGE', 'auto'))
    p.add_argument('--limit', type=int, default=int(os.environ.get('KARAOKE_BATCH_LIMIT', '10000')))
    p.add_argument('--processing-workers', type=int, default=int(os.environ.get('KARAOKE_PROCESSING_WORKERS', '8')))
    p.add_argument('--upload-workers', type=int, default=int(os.environ.get('KARAOKE_UPLOAD_WORKERS', '16')))
    p.add_argument('--download-workers', type=int, default=int(os.environ.get('KARAOKE_DOWNLOAD_WORKERS', '16')))
    p.add_argument('--max-inflight', type=parse_inflight, default=os.environ.get('KARAOKE_MAX_INFLIGHT', 'auto'))
    p.add_argument('--poll-seconds', type=float, default=float(os.environ.get('KARAOKE_POLL_SECONDS', '3')))
    p.add_argument('--job-timeout', type=float, default=float(os.environ.get('KARAOKE_JOB_TIMEOUT', '86400')))
    p.add_argument('--no-retry-failed', action='store_true')
    args = p.parse_args(argv)
    # Old Compose installations may retain their local .env after a code pull.
    if args.api.rstrip('/') == RETIRED_API:
        log('[CONFIG] Retired GPU endpoint replaced with the current API; new TLS CA and token required')
        args.api = DEFAULT_API
    if args.download_workers > 16:
        log('[CONFIG] Download workers capped at 16 (server stream limit)')
        args.download_workers = 16
    try:
        token = os.environ.get('KARAOKE_BATCH_TOKEN') or args.token_file.read_text(encoding='utf-8-sig').strip()
        ca = args.ca_bundle if args.api.startswith('https://') else None
        settings = BatchSettings(source=args.source, output=args.output, state=args.state,
            api=args.api.rstrip('/'), token=token, ca_bundle=ca, language=args.language, limit=args.limit,
            processing_workers=args.processing_workers, upload_workers=args.upload_workers, download_workers=args.download_workers, max_inflight=args.max_inflight,
            poll_seconds=args.poll_seconds, job_timeout=args.job_timeout, retry_failed=not args.no_retry_failed)
        return run_batch(settings)
    except (OSError, ValueError, RuntimeError, requests.RequestException) as exc:
        log(f'[FATAL] {type(exc).__name__}: {exc}')
        return 1


if __name__ == '__main__':
    raise SystemExit(main())

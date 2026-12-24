# MP3 to karaoke client â€” 8-GPU replacement server

This client is configured for the new karaoke API at
`https://137.175.22.196:46374`. Do not start it until the GPU server has
passed the real-output pilot and is accepting uploads. The retired endpoint
from the previous GPU is automatically remapped if an old local .env is
still present after a pull. Other explicitly configured endpoints are
unchanged. Install the new private TLS CA and bearer token before running.

Use Docker Desktop in Linux-container mode on the Windows client device.
The source directory must exist: `D:\editorBackend\Karoke_Process`.
The separate abuse-check API is not used.

## Fresh first batch (preserve the old run)

For a fresh 10,000-song run, extract this client into a **new empty client
folder**. The new default receipt/manifest folder is `state-v2/` and the
video destination is `output/` in that client folder.

If you intentionally reuse an earlier client folder, first stop its old
container and rename or move the old `output`, `state` / `state-v2`
folders to separate backup names. Keep those files; do not delete or merge
them with the fresh run. Do not overwrite earlier outputs, including videos
that may be flawed. Never run two client versions against the same state.

Private connection files: `credentials/token.txt` and `credentials/ca.pem`
must be the **new server's** token and TLS CA. These are mounted read-only
in the container and excluded from its Docker image. Never mix credentials
from the old GPU, commit them, or disable HTTPS verification.

## Start or resume with one command

Run in PowerShell from this client folder:

```powershell
docker compose up --build --abort-on-container-exit --exit-code-from karaoke-client
```

The ready-to-use `.env` includes these defaults:

- Input: `D:\editorBackend\Karoke_Process` (recursive, MP3 only, read-only).
- Output: `./output`, preserving the input subfolder hierarchy and
  filename `<original stem>_Karaoke.mp4`.
- State: `./state-v2`, containing manifest and per-song delivery receipts.
- First batch: up to 10,000 files, deterministic folder/name order.
- 16 server processing slots, 32 separate upload slots, 16 downloads.
- 48 active server jobs (16 conversion + up to 32 queued/uploading).
- Up to 80 tracked client jobs (active reservations and pending transfers); never more than 16 simultaneous output downloads.
  Every observed completed conversion opens a replacement upload slot
  immediately; it does not wait until the video is downloaded or ACKed.
- Language: auto. Set `KARAOKE_LANGUAGE` for an explicitly known language.

The client requires a healthy API whose configured processing, upload and
active-job counts match these settings. It refuses to upload during a
preparation hold. Transfer concurrency is a capacity limit; actual
utilization depends on available files, network, server and disk speed.

Original MP3s are never changed or removed. Each completed video is downloaded
to a temporary file, checked for exact byte count and SHA-256, then published
without overwriting existing files. Only after a verified local video exists
does the client acknowledge the delivery. The GPU deletes the corresponding
job workspace only when it accepts that ACK and returns its cleanup receipt.
Automatic karaoke output is not a human-reviewed publication.

## Resume the same batch

Run the same Docker command after interruption. Do not delete `state-v2`
while jobs are active. Existing verified outputs are skipped; failed
downloads never trigger cleanup, and job failures are reported without
blocking the rest of the batch. Final counts go to
`state-v2/last-summary.json`.

The client also supports future server replacement without a fresh batch:
verified local outputs are never re-uploaded merely because an API endpoint
changes. Their original receipt is preserved. If old-server cleanup is
unconfirmed, the local result is reported separately, not as GPU-cleaned.
A missing remote job with no verified local result is resubmitted safely,
and unresolved old-endpoint receipts are archived before a new endpoint-
specific idempotency key is assigned. This migration behavior is not a
request to reuse earlier flawed outputs in the fresh run above.

## Interrupted streams and restarting the client

The client retries an interrupted MP4 download (including HTTP
IncompleteRead/ChunkedEncodingError and temporary service/network failures)
using explicit 512 KiB byte ranges, shrinking to 256 KiB after an interruption.
Successful ranges and interrupted ranges that add new bytes reset the retry
counter; only eight consecutive attempts without progress exhaust retries.
A hidden .part file in the output folder is bound to the server job URL,
expected SHA-256 and size. Valid range responses append only at the exact
retained offset; older servers returning a full response restart safely.
No ACK is submitted until the complete MP4 matches both the server's declared
size and SHA-256 and is atomically published. If all attempts fail, the
partial file and pending receipt in state-v2 remain; rerunning the same
command resumes from the retained bytes without re-uploading the MP3.

Temporary HTTP failures and transient TLS EOF / connection-reset failures are
retried for status, upload and ACK (idempotent requests) and for both output
headers and streamed bodies. Retries use exponential backoff with random
jitter, a 30-second delay cap and bounded deadlines. Eight consecutive output attempts without progress are allowed before retaining
the pending receipt for a subsequent rerun.
Invalid certificates, hostname mismatch, incompatible TLS protocol,
permanent HTTP errors, integrity failures and unexpected statuses remain
visible technical failures. Certificate verification is never disabled.
Status polling defaults to 3 seconds (KARAOKE_POLL_SECONDS=3), reducing
request pressure without changing 16 processing / 32 upload / 16 download
workers, 48 active server jobs, or 80 tracked client jobs.

**Recommended after a download interruption:** keep state-v2 and output intact
and rerun the Docker command. The retained receipt recovers any pending
completed MP4 without re-converting it.

**Only if a fresh client-side reset is intentional:** stop the previous client
first, and archive its stale receipt directory. This does not delete any
original MP3 or video. Run these commands in PowerShell in the client folder:

```powershell
docker compose stop karaoke-client
if ($LASTEXITCODE -ne 0) { throw 'Stop failed; do not reset while the client runs.' }
$stamp = Get-Date -Format 'yyyyMMdd-HHmmss'
if (Test-Path -LiteralPath '.\state-v2') {
    Rename-Item -LiteralPath '.\state-v2' -NewName "state-v2-backup-$stamp" -ErrorAction Stop
}
```

If starting all songs from the beginning, use a new empty output directory.
The safest option while retaining the configured ./output path is to archive
the old directory without deleting it:

```powershell
if (Test-Path -LiteralPath '.\output') {
    Rename-Item -LiteralPath '.\output' -NewName "output-backup-$stamp" -ErrorAction Stop
}
docker compose up --build --abort-on-container-exit --exit-code-from karaoke-client
```

The old outputs remain intact in output-backup-*; new outputs use ./output.
If you archive only state-v2 and deliberately keep ./output, existing videos
without matching current receipts are conflicts, not silently skipped or
overwritten. To leave the old output directory in place and still regenerate
all songs, change KARAOKE_HOST_OUTPUT_DIR in .env to a new empty output folder
before starting, and retain that setting for subsequent retries.

Never reset or delete the server's live job data from the client. A client
reset alone does not clear old queued jobs on a GPU still running them. For a
full fresh GPU run, the operator must first confirm the intended server state.

## Songs the server cannot convert

A server-classified per-song skip is terminal, not a failed batch. The client
prints [SKIPPED] with the server's reason, records the reason persistently,
and immediately continues with the other MP3s. It does not download or
acknowledge a nonexistent video. Re-running the same batch leaves previously
skipped songs alone, unless the source or server endpoint is changed. The
final summary separates skipped songs, verified videos, and infrastructure
failures. Network/HTTP/TLS, integrity errors, unexpected statuses and
unrecoverable download interruptions remain visible technical failures.
## Automatic scoped GPU stop after exactly 10,000 selected songs

After the final song, the client re-verifies all 10,000 unique manifest entries.
Every successful local MP4 must match its recorded SHA-256 and byte count, and
its current-server receipt must explicitly confirm GPU cleanup. Every skipped
song must have an explicit server skip receipt and reason. No unresolved
technical failures, pending downloads, stale-server receipts, unconfirmed
cleanup, duplicate job IDs, unknown local output or changed input/output are
permitted. A shorter batch never triggers automatic stopping.

When and only when this complete proof passes, the client records a durable
stop intent in state-v2/batch-finish.json and calls the authenticated server
finish endpoint with the exact manifest job IDs. The server independently
checks terminal job states and cleanup, then accepts a scoped GPU stop.
The client logs stop acceptance; it does not claim the machine is already off.
No cloud-provider token or credentials beyond the karaoke API token are used.

If the finish response is interrupted, pending/rejected finalization is
explicitly logged (exit code 2) without changing the verified local files.
Keep state-v2 and output; rerun the same Docker command. The client validates
the proof again and retries only the exact prior finish request, with no
new upload, download or ACK. An already accepted finish receipt never sends
another stop request. A technical song failure still exits with code 1.
Do not reset state-v2 when finalization is pending.
## Worker settings

The new server is configured as:

```dotenv
KARAOKE_PROCESSING_WORKERS=16
KARAOKE_UPLOAD_WORKERS=32
KARAOKE_DOWNLOAD_WORKERS=16
KARAOKE_MAX_INFLIGHT=auto
```

Leave `KARAOKE_MAX_INFLIGHT=auto`. Active capacity is three times the
processing count; total tracked capacity defaults to five times it.
The older 8/16/16 profile derives 24 active and 40 tracked jobs by changing
only the three worker counts. Server health must match the selected profile.
Do not change these worker counts unless the receiving server is configured
accordingly.

## Verification without contacting the real GPU

Run `python -B -m unittest -v test_client` (Python 3.11+, requests installed)
to exercise the client against a local fake API using synthetic fixture bytes.
The tests cover independent upload and download capacity, active-window
replenishment, output integrity, no overwrite, endpoint migration, backlog
recovery, idempotent resume and acknowledgement. No actual song is processed
by the fixture tests.

## Song title and artist

The client reads ID3v2 and ID3v1 metadata from each original MP3 and sends
existing title/artist tags to the conversion server as UTF-8 metadata.
Standard track title and performing artist tags take precedence; explicit
custom title/artist tags and album artist are fallbacks. Missing or malformed
tags are omitted rather than invented, and the server may use its own tag
reader or display the source filename/Unknown Artist when tags are absent.
The MP3 itself is never modified, and no external metadata service is used.

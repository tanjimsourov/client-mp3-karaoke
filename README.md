# MP3 to karaoke client — 8-GPU replacement server

This client is configured for the new karaoke API at
`https://38.34.175.110:33076`. Do not start it until the GPU server has
passed the real-output pilot and is accepting uploads.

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
- 16 server processing slots, 32 separate upload slots, 32 downloads.
- 48 active server jobs (16 conversion + up to 32 queued/uploading).
- Up to 80 tracked client jobs (active reservations and pending transfers).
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

## Worker settings

The new server is configured as:

```dotenv
KARAOKE_PROCESSING_WORKERS=16
KARAOKE_UPLOAD_WORKERS=32
KARAOKE_DOWNLOAD_WORKERS=32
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

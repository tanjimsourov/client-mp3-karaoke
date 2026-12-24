# MP3 to karaoke client

Use this folder on the Windows client device that has Docker Desktop running
in Linux-container mode and the input directory `D:\editorBackend\Karoke_Process`.
The GPU service must already be online and healthy with 8 conversion workers.
The separate GPU abuse-check API is NOT used.
The client refuses to upload when the server reports a preparation hold. Retry the same command after activation.

Private connection files: `credentials/token.txt` and `credentials/ca.pem`.
Keep both with this client, but never commit them or send them to anyone else.
They are only read by the running container; the Docker image excludes them.
Do not disable HTTPS verification.

## Start or resume with one command

Run in PowerShell from this folder:

```powershell
docker compose up --build --abort-on-container-exit --exit-code-from karaoke-client
```

Defaults:

- Input: `D:\editorBackend\Karoke_Process` (recursive, MP3 only; read-only mount)
- Output: `D:\editorBackend\Karoke_Process\karaoke-output`, preserving the input
  subfolder hierarchy, filename `<original stem>_Karaoke.mp4`.
- First batch: up to 10,000 files, deterministic folder/name ordering.
- Exactly 16 upload slots and 16 download slots, independent of polling.
- 48 total in-flight jobs so server processing remains fed by a rolling queue.
  This is client concurrency, not a promise that 16 uploads, 16 downloads and 8 GPU workers
  can run at every instant; network, queue capacity and available source files
  affect utilization.
- Language is auto; override `KARAOKE_LANGUAGE` in a local `.env` if desired.

The original MP3s are never changed or removed. The client checks the input hash,
then downloads each completed video to a temporary file and verifies its exact
byte count and SHA-256 before publishing. Existing unknown outputs are never
overwritten. An ACK is sent only after the verified video is saved on the client
device. The GPU deletes the corresponding UUID workspace only when it accepts
that ACK and returns a cleanup receipt. A failed download cannot trigger GPU
cleanup. Automatic karaoke output is not a human-reviewed publication.

Job IDs, the fixed batch manifest, output hashes and cleanup receipts persist in
`./state`. Re-run the same command after an interrupted upload/export/download
or failed ACK. Already verified videos with confirmed GPU cleanup are skipped.
Job failures are reported and do not block the remaining batch; failed
conversions can be retried on a later run. Do not delete the state folder during
a batch. The final counts are also saved in `state/last-summary.json`.

You can copy `.env.example` to `.env` to change host paths or select a smaller
pilot BEFORE the first run. The input directory must exist. Docker Desktop must
have permission to share drive D:. To start a different frozen batch, archive the
existing state folder only after all expected ACKs have succeeded and select the
next source set explicitly.

## Verification without connecting to the GPU

Run `python -B -m unittest -v test_client` (Python 3.11+, requests installed)
to exercise the client against a local fake API using synthetic fixture bytes.
It verifies upload concurrency, independent queue replenishment, output
integrity, no-overwrite protection, idempotent resume and acknowledgement.
No actual MP3 is processed by the fixture tests.
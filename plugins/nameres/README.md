# NameRes data releases

`NameResDumper.get_release()` reads RENCI's
[`latest/VERSION.txt`](https://stars.renci.org/var/babel_outputs/latest/VERSION.txt),
validates the `Babel YYYYmonDD` first line, and downloads the configured synonym
files from that dated release's `synonyms/` directory. All files in a run use
the same release, even if `latest` changes during download or decompression.
Transient marker request failures are retried four times with bounded request
timeouts. Missing or malformed markers fail the run without queuing downloads.

The `src_dump` document for `_id: "nameres"` retains `completed_download` alongside
the SDK's `download` attempt record. It contains `release`, `data_folder`, a
`files` list of decompressed filenames and byte sizes, and a `complete` flag.
The SDK preserves this separate record when it replaces `download` on status
updates. No local manifest file is required.

A normal download skips when the upstream release and folder match that record,
`complete` is true, and all expected text files still have their recorded sizes.
The compressed files may be gone. `Publication.txt` may be empty, matching
Babel's output; other expected text files must be nonempty.

Starting an actual download persists `complete: false` before any file writes.
After decompression succeeds, the dumper verifies the text files and absence of
their gzip archives, then records the new completed release with SDK success.
Interrupted transfers and decompression failures cannot reuse an invalidated
record. A version lookup failure preserves a previously completed copy, and a
later successful lookup can skip without the SDK's automatic retry forcing a
download. Explicit `force=True` downloads an already current release. An older
upstream marker is rejected, including under force. `check_only=True` does not
write completion metadata or modify files.

Existing deployments without a completion record establish it on their next
successful dump. Decompression and upload batching retain their existing design;
decompression worker errors are propagated before success is recorded. Post-only
processing uses the recorded release without another upstream version request.
Uploaded source metadata links to the dated release, preserving the URL format
read by NameResolutionAPI's status endpoint.

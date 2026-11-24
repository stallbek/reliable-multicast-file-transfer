# Design Choices

## One initial pass and on-demand retransmission

We send one file at a time and multicast each original chunk once. When the sender announces that the initial pass is complete, a receiver asks for the chunk ranges it missed. These requests act as negative acknowledgments (NACKs), so receivers only send feedback when they need data. Waiting until the end avoids requesting chunks that are still on their way, though a receiver that joins halfway through has to wait before it can fill in earlier gaps.

The sender merges overlapping requests and multicasts the requested chunks. This lets several receivers use the same retransmission. A receiver can request the same range again if it still has missing chunks. 

## Periodic announcements and file metadata

The sender announces the session at startup, when the initial pass finishes, and about every two seconds while it runs. Each announcement gives receivers the session ID, the number of files, and whether the initial pass is complete. A late receiver can discover the session even after the original chunks have been sent.

We send each file’s metadata just before its original chunks. A receiver that missed the metadata can request it during or after the initial pass. This keeps the recurring announcements small while still letting a late receiver learn the filename, chunk size, and checksum it needs.

## CRC32 for chunks and complete files

Each chunk carries a CRC32 checksum. The receiver can discard a chunk that fails this check and request it again. The file metadata also carries the original file’s CRC32. The receiver checks the whole reconstructed file before marking it complete.

Computing the whole-file CRC32 means reading each source file once before sending it. We reuse a small buffer for that scan and stream the chunks during the transfer. For a retransmission, the sender reads the requested chunk directly by its offset. This keeps file I/O memory use low even for large files.

## Writing chunks directly to disk
 
The receiver writes each chunk to `<name>.part` at its byte offset (sequence number times chunk size) as soon as it arrives, instead of buffering the file in memory. A bitmap with one bit per chunk records which chunks are on disk. Out-of-order chunks and retransmissions land directly in their final place, so the receiver needs no reordering buffer, and a duplicate is detected with a single bit test.
 
Memory use is therefore set by the chunk count, not the file size. For our largest test file of 259 MB, or 252,840 chunks, the received and dropped bitmaps together take about 62 KiB per receiver, instead of 259 MB to buffer the file. The cost is one small disk write per chunk, which the operating system's page cache absorbs; receivers kept up with about 1,090 packets per second without loss.
 
## Timing and shape of repair requests
 
A receiver requests repairs only after the initial pass is complete and no new chunk has arrived for 300 ms. This way it never asks for chunks that are still on their way. After a request it waits at least one second, plus a random delay of up to 200 ms, before asking again. The pause avoids repeating a request while its retransmission is still arriving. The random delay keeps receivers that lost the same chunks from asking at the same moment: often one asks first and its multicast retransmission fills the others' gaps.
 
Each request names a half-open range of missing chunks, so a gap costs one small packet whatever its length. A receiver that joined late recovered 61,760 missing chunks with a single request. To bound control traffic when losses are scattered, a receiver sends at most 64 ranges per file in one round and leaves the rest for the next round. Requests go to the sender by unicast, using the source address of the sender's packets, so they never reach the other receivers.
 
## Verifying and saving files
 
Besides the chunk CRC32, the receiver checks that each chunk's length and chunk count agree with the file's metadata before writing it. When every chunk has arrived, it reads the whole file back from disk and compares its CRC32 with the one in the metadata. Reading back covers write errors as well as network errors.
 
Only a file that passes is moved from `receiver<n>.parts/` into `receiver<n>/` under its real name, so the output folder only ever holds complete, verified files. If the check fails, the receiver empties the file and requests every chunk again. After saving, the receiver also prints the file's SHA-256. CRC32 is meant for accidental corruption; SHA-256 lets anyone confirm a copy independently with `Get-FileHash` or `sha256sum`.
 
## Late receivers, restarts and failures
 
A receiver follows the first session ID it hears from any packet, since a late receiver may hear a chunk before an announcement. For every announced file whose metadata it lacks, it requests the metadata. The two-second announcements double as its retry timer, so a lost request or reply is simply repeated at the next announcement. Chunks that arrive before their file's metadata cannot be placed; the receiver skips them and recovers them later with a repair request.
 
No component waits for a receiver. Stopping one therefore blocks neither the sender nor the other receivers. A restarted receiver empties its old `.part` files in `receiver<n>.parts/`, since it cannot tell which bytes were valid, and recovers like a late receiver. If the session ID changes, the sender has restarted: the receiver deletes its unfinished files and follows the new session.
 
## Simulating packet loss
 
`--drop n` discards every original chunk whose number plus one is a multiple of n, for example chunks 19, 39 and 59 when n is 20. The rule is deterministic, so every run drops the same chunks. Retransmitted chunks are never dropped; otherwise a chunk could be lost on every attempt and the file would never finish. The receiver logs each dropped chunk, the ranges it requests, and each dropped chunk it recovers.
 
## Receiver statistics
 
Each log line carries a millisecond timestamp, so events can be compared across terminals. When it finishes, a receiver prints files and bytes saved, time since it joined, throughput in packets and KB per second, and chunks received in the initial pass and by repair. It also prints duplicate, dropped, corrupt and mismatched chunks, checksum failures, and the number of requests, repair ranges and rounds. A receiver cannot see when the sender's first packet left, so it measures time from when it joined. End-to-end latency runs from the sender's first packet until the last participating receiver verifies its final file.
 
## Testing
 
All five test scenarios passed on one Windows machine. A receiver that joined 6 s into the 259 MB transfer recovered the 8,369 chunks it missed with one request. With `--drop 20`, the three dropped chunks were requested about 330 ms after the initial pass and arrived about 30 ms later. The basic transfer also passed across a Windows PC and a MacBook on the same Wi-Fi. Our home router forwarded multicast between Wi-Fi clients but not between Ethernet and Wi-Fi. Over Wi-Fi, one metadata reply was genuinely lost; the receiver asked again at the next announcement and finished normally.
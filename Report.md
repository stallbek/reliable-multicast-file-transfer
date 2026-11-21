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

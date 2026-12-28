## design decisions

#### dense vs sparse indexing

...

#### one single index vs index per segment

#### truncate vs rebuilding index on restart

- although truncating is fast since we can just make one syscall, it doesn't handle the case where the write failure happened on the index.
- in this case the index would be longer than the log, and so truncating it would do nothing.
- rebuilding the index handles all cases, and although it costs O(size of last segment), we are scanning that segment anyway for the CRC checks.

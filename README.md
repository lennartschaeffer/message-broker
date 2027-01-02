### what this project is

a log-based message broker written in Go.

i wanted to learn more about distributed systems, and after reading some chapters from DDIA about storage engines and data streaming, i thought the append-only log (used in technologies like Kafka) was pretty cool.

currently there's two main components to the broker: the storage engine, and the tcp server.

### the storage engine

the log itself is a set of files called segments, each segment containing records in the format `[crc][size][data]`, all stores as raw bytes.

crc and size are always a fixed amount of bytes, and `size` tells us how many bytes the `data` piece will be. we use a crc as a way to validate that data hasn't been corrupted when reading a record or on a restart.

writing records to these logs is very fast, since we always append to the end of the latest segment (rolling over to the next one if needed), and no data is ever updated/rewritten.

reading from the logs was an interesting part to learn about. when you read from the log, you specify the `offset` of the record you want to read. the offset is essentially just a monotonically increasing id for records in the log. the naive approach is to just scan the whole log, segment by segment until we find the record, but this is obviously very slow.

to address this, we use an index. the idea of an index is you store a mapping of `offset : byte position in the log segment` of each record. this way, you only have to scan the index (likely containing way less bytes to scan than the log segment) and then you can jump straight to the byte position of the record and read it.

the two kinds of index approaches i tried were dense and sparse indexing.

dense indexing means there is exactly 1 record in the index for every record in the log. my dense index records were of the form `[offset][bytePosition]`. so if you know the `base offset` of your index (the first offset in the corresponding segment), and you also know how many records are in the index (which you can calculate), you can find the index record, and therefore the bytePosition of the offset you're looking for pretty much instantly. the only looping you need to do is finding the right segment who's offset range contains the target offset.

sparse indexing works a bit different, instead of having a matching index record for every log record, we only store an index record for every `N` bytes of log records. at the cost of a slightly slower lookup time, its evident that we will save a lot of space with this approach compared to dense indexing. to address the fact that we cannot calculate the exact position in our index to read from anymore (like we could with dense indexing), we use a different approach. since offsets are monotonically increasing, we can binary search our index file, trying to find an offset as close as possible (before, not after) to our target offset. once we find the closest index record, we will jump to that bytePosition in the log and iterate through records until we find the record that matches our target offset.

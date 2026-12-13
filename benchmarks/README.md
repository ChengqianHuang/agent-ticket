# SQLite qualification fixture

Run `python3 -m benchmarks.sqlite_history` from the checkout. The script creates a temporary database and removes it afterwards. [Before](before.json) records schema 3 with history scans. [After](after.json) records schema 4 with the reply index and bounded reads. Both used Python 3.14.7 and SQLite 3.53.4 on Darwin arm64.

The fixture creates one ticket, one question and an accepted reply followed by 10,000 comments. It times 30 reads of each kind. Four threads with independent database connections then append 250 comments each to the same ticket. The script verifies contiguous sequences. Timings use a monotonic clock. The BEGIN measurement includes SQLite call overhead and time waiting to acquire the write lock.

| Measurement | Before | After |
| --- | ---: | ---: |
| Reply replay median | 22.3007 ms | 0.0295 ms |
| Full read median | 22.3832 ms | 22.7761 ms |
| Last 50 events median | unavailable | 0.1120 ms |
| Write p95 | 0.0851 ms | 0.0944 ms |
| BEGIN IMMEDIATE p95 | 0.0015 ms | 0.0016 ms |
| Longest BEGIN IMMEDIATE | 62.4640 ms | 63.6609 ms |
| Failed writes | 0 | 0 |
| Database after close | 3,649,536 bytes | 3,657,728 bytes |

These are single local runs with warm caches. The indexed lookup avoids reading unrelated history. Full scans remain linear. Contention still produces occasional long waits. The small write timing difference needs repeated measurements before attributing it to the index.

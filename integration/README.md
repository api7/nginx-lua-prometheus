This is a simple integration test for nginx-lua-prometheus.

The test runs nginx-lua-prometheus with four workers in the official OpenResty
container pinned in `image.sh`. Run `./test.sh` here with Docker, Go and curl installed.
Then a small Go program starts several concurrent HTTP clients sending
requests to nginx in a loop for a predefined amount of time. After all requests
are sent, the test collects metrics and compares request counters with the
total number of requests sent by clients. A few other metric checks are
performed as well.

Before generating traffic, the test runs shared-dictionary regressions for
stale-slot discovery, renewal races, alias reclamation, and the public gauge
API. The renewal test inserts a reader between the writer's dictionary read and
renewal to reproduce a process interleaving.

The final stage (`./cold.sh`) runs separately with 4 and 16 workers. Each
worker queues six observations per route for 5000 routes in the log phase
while the index lock is held. Once all workers have queued their writes,
timers drain the queues concurrently. Two scrapes verify every status and
traffic series, each latency bucket, count and sum, and reject duplicate
or unexpected samples. This test checks correctness.

This is a simple integration test for nginx-lua-prometheus.

The test runs nginx-lua-prometheus with four workers in the official OpenResty
container pinned in `test.sh`. Run `./test.sh` here with Docker and Go installed.
Then a small Go program starts several concurrent HTTP clients sending
requests to nginx in a loop for a predefined amount of time. After all requests
are sent, the test collects metrics and compares request counters with the
total number of requests sent by clients. A few other metric checks are
performed as well.

Before generating traffic, the test runs shared-dictionary regressions for
stale-slot discovery, renewal races, alias reclamation, and the public gauge
API. The renewal test inserts a reader between the writer's dictionary read and
renewal to reproduce a process interleaving.

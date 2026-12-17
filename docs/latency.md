# Firestorm latency telemetry

## SQLite: Web and Dispatch logs

Look for `firestorm.sqlite.query` JSON messages in Web and Dispatch stderr/journals (for example,
`journalctl --user -u firestorm-web@pilot -u firestorm-dispatch@pilot -g firestorm.sqlite.query`).
By default, each process logs successful SQLite phases taking **50 ms or more**, and failures
at any duration, at warning level. There are at most 60 records per process per 60-second window;
the next emitted record reports the number suppressed by the cap. Fast successes do not count
against this limit. For a short diagnostic capture, set `FIRESTORM_SQLITE_TIMING=all` in the
process environment before starting Web and/or Dispatch. This logs fast successes too and removes
the rate cap. Unset it after diagnosis; normal workloads can be noisy in `all` mode.

```json
{"event":"firestorm.sqlite.query","database":"dispatch","query":"all_supervisor_branches","phase":"fetch","elapsed_ms":52.834,"outcome":"ok","suppressed":0}
```

- `database` is `web` or `dispatch`, not a filename or process role. Web can read Dispatch;
  Dispatch can write to the Web database. `query` is the generated method name even for a
  composed lazy result. Unnamed work uses fixed names such as `setup_pragma`, `statement`,
  `batch`, `script`, `begin`, `commit`, `rollback`, or `transaction_exit`. These records never
  include SQL text, parameters, row data, file paths, or exception messages.
- Timing uses a monotonic clock around the SQLite calls on Firestorm's synchronous store
  connections (writers and `read_only` readers). `execute` includes SQLite's initial stepping
  and any implicit transaction work inside that call. `fetch` measures one `fetchone`, `fetchmany`,
  or `fetchall` call, including later stepping and SQLite row factories. Cursor iteration adds up
  the time spent inside `next()` (not consumer time), emitting a `step` phase at 50 ms of accumulated
  stepping or on exhaustion, error, re-execute, or explicit cursor close. Generated lazy iterators
  close their cursors on completion or explicit generator close.
- `outcome` is `ok`, `busy`, `locked`, or `error`. Elapsed time includes SQLite busy-handler
  waiting; Python's SQLite API doesn't split that wait out. If a wait succeeds it is still `ok`;
  if it fails with `SQLITE_BUSY` or `SQLITE_LOCKED` (including extended codes), it is `busy` or
  `locked`. The instrumentation does not retry or change transaction handling.
- Each phase is compared to the threshold on its own; don't interpret a count of records as a count
  of queries. Separate fast fetch calls are not summed, and unconsumed or abandoned cursors can
  lose the final sub-50-ms iteration remainder. This does not profile connection open/close, Python
  mapping after fetching, schema compilation against separate scratch databases, standalone tools
  that open their own SQLite connections, custom cursor factories, or the async anosqlc runtime.

## HTTP: Web request duration histogram

`firestorm_http_request_duration_seconds` (`_bucket`, `_sum`, `_count`) is a per-Web-process
Prometheus histogram. Labels are `route` (matched route template or mount point, e.g.
`/api/tanks/{tank_id}` or `/app`), `method` (standard HTTP method or `OTHER`), and `status_class`
(`1xx`–`5xx` or `incomplete`). Unmatched paths and automatic trailing-slash redirects use the
single `unmatched` route label; explicit redirects use their matched template. A 405 uses the
router's partial match. No request paths, query strings, or identifiers enter labels.

Timing runs from Web's HTTP ASGI middleware entry through sending the final body (or trailers or
file-send handoff) to the ASGI server. It doesn't measure proxy/auth time, socket delivery, or work
started after the response is complete. Streams are observed once when they finish, not per chunk;
a stream that stays open is not counted yet. A request that aborts or disconnects without completing
is `incomplete`, except an uncaught app exception before response start, which is `5xx` (Starlette
sends the 500). Handled errors use their response status. WebSockets and lifespan events are not
observed. Recording or scraping the histogram does not read or write any file or database.

No scrape listener is started by default. To scrape a Web process, set `FIRESTORM_METRICS_PORT`
(e.g. `9898`) in that process's environment and start it. The exporter listens only on `127.0.0.1`;
there is **no** metrics route on the console listener or its public proxy. Choose an unused fixed
port: opting in makes a successful exporter bind a startup requirement for Web. From the Web host:

```sh
curl --fail http://127.0.0.1:9898/metrics
```

Example Prometheus job for a scraper running on that host or in the same network namespace:

```yaml
scrape_configs:
  - job_name: firestorm-web
    metrics_path: /metrics
    static_configs:
      - targets: ['127.0.0.1:9898']
```

For a remote scraper, use an operator-approved private transport to the loopback port, not the
public console ingress. Scrape each Web instance separately (use distinct local ports for multiple
instances on one host). Deployment, service environment changes, and Prometheus job provisioning
are separate operator steps; none are part of this change.

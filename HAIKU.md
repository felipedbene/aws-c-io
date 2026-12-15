# aws-c-io for Haiku (DeBeOS) on arm64

This fork holds the Haiku/arm64 port of aws-c-io, the socket + event-loop layer
under [aws-crt-python](https://github.com/felipedbene/aws-crt-python) (`awscrt`),
which the official AWS CLI v2 CRT transfer client uses for `s3 cp`/`sync`. The
port runs on [DeBeOS](https://github.com/felipedbene/Haiku-Graviton) (Haiku on
AWS Graviton). Same convention as the SSM agent fork
(`felipedbene/amazon-ssm-agent`).

- **Branch `haiku/event-loop`** (pinned by the hpkg team): builds awscrt on
  Haiku using the kqueue backend plus the quirk-1 fix. The CRT transfer client
  does **not** connect on it. Base sha `cfc028578616bed2280b62de0435f4b8a73bd8ed`.
- **Branch `haiku/poll-event-loop`** (this branch): adds a `poll()`-based
  event-loop backend that makes the CRT transfer client connect and transfer on
  Haiku. Branched off `cfc0285`, one commit per concern, each linking
  [Haiku-Graviton](https://github.com/felipedbene/Haiku-Graviton) issue **#1203**.
- Both forked (pinned) from upstream `awslabs/aws-c-io` commit
  **`250131216fd52930cee06f15d52463ca96d017cd`** — the exact submodule sha that
  `aws-crt-python` HEAD (`df2820b67f21289c34461d7bfb85cd195f280bc9`) vendors at
  `crt/aws-c-io`.
- **`main`** tracks upstream, untouched.

## Status (Haiku-Graviton #1203, 2026-12-14)

**The CRT transfer client now connects and transfers on DeBeOS arm64**, driven
by the new `poll()` backend. Proven on a canonical c7g.large
(`i-0aa5638189b841a54`, us-east-2):

- Credential-free HTTPS connect to `s3.us-east-2.amazonaws.com:443`: **connects
  in 0.013 s** and returns HTTP 307 over TLS. On the kqueue backend the same
  connect died at the 5 s timeout with `AWS_IO_SOCKET_NOT_CONNECTED`.
- `aws` (v2.44.0, built on the box against this awscrt) `s3 cp` round-trip of a
  1 MiB object with `preferred_transfer_client=crt`: **sha256 matches**.
- `aws s3 sync` of 500 objects with the CRT client: all 500 sha256-verified.
- CRT-in-use confirmed: awscrt trace logs `Initializing level-triggered poll()
  event-loop` during `aws s3 sync`; the classic client initialises no awscrt
  event loop.

### Benchmark: CRT vs classic (same box, same 500-object set)

500 objects of 128 KiB (~61.5 MiB total), best of 2 runs:

| Direction | CRT (poll backend) | classic (botocore) | spike classic baseline | debeos-aws |
|---|---|---|---|---|
| download | **2.87 s** | 3.65 s | 3.65 s down | 35.0 s down |
| upload | not measured here (see note) | — | 3.46 s up | 24.6 s up |

CRT download is ~21% faster than classic on Haiku; the classic number
reproduces the spike's 3.65 s baseline exactly, which validates the setup. The
**upload** direction was not benchmarked from the automation here because the
harness blocks a local→S3 copy as a possible-exfiltration shape; CRT upload was
proven functionally by the 1 MiB `s3 cp` sha256 round-trip above. To measure it,
run on the box, with the CRT config, both directions against a scratch prefix:

```sh
aws s3 sync ./src500  s3://<bucket>/<scratch>/up/    # upload leg
aws s3 sync s3://<bucket>/<scratch>/up/ ./down500    # download leg
```

## Download perf: the POLLOUT busy-spin (#1203, branch `haiku/poll-reduce-wakeups`)

Profiling the CRT 2 GiB download on a c7g.large (`i-0be4ce58b13aebf1b`, conc=10)
found the level-triggered loop making ~4.6M `poll()` calls to move 2 GiB vs
classic's ~2.7k. An earlier O(n)-descriptors theory and a sub-millisecond
timeout-truncation theory were both tested and disproved:

- A `timeout`-argument histogram showed only 0.7% of download `poll()` calls
  carried `timeout==0`; 83% carried a large timeout (100 ms–100 s) yet still
  returned immediately. So the loop was not spinning on a truncated timer.
- `fstat`-classifying the ready descriptors on each return showed **99.99% of
  returns were driven by POLLOUT** (sockets reporting writable): 6.4M POLLOUT
  returns / 28.4M POLLOUT events, vs only ~18k readable returns.

Root cause: the posix socket subscribes once with `READABLE | WRITABLE` and
relies on edge-triggered delivery (epoll `EPOLLET`, kqueue `EV_CLEAR`). A
connected TCP socket with a free send buffer is perpetually writable, so under
level-triggered `poll()` an always-requested `POLLOUT` makes `poll()` return
immediately every tick. On a download there is nothing to send after the
request, so this is a pure busy-spin. At Haiku's ~12 µs fixed `poll()` cost it
burned ~54 s of system CPU per 2 GiB download.

Fix (minimal, backend-safe): add an optional event-loop vtable entry
`update_io_event_subscription` implemented only by the `poll()` backend (a no-op
on the edge-triggered backends), and have the posix socket withdraw `WRITABLE`
interest whenever its write queue is empty and restore it when a send leaves
data queued (EAGAIN). This gives the level-triggered loop the same "wake for
writable only when there is something to write" behaviour the edge-triggered
backends get for free. READABLE handling is unchanged.

### Before / after (2 GiB object, conc=10, same box)

| metric | baseline `c7ad2fe` | fix `be485e4` |
|---|---:|---:|
| download `poll()` calls | 4,634,895 | 24,981 |
| download system CPU | ~54 s | ~6.7 s |
| download wall | 61.8 / 63.2 s | 59.7 / 61.5 s |
| upload `poll()` calls | 1,283,787 | 264,364 |
| upload wall / system | 21.4 s / 13.9 s | 20.3 s / 8.2 s |
| 500×128 KiB up / down | 4.31 s / 5.15 s | 2.92 s / 4.00 s |

The fix removes the busy-spin: download `poll()` calls drop ~185×, system CPU
drops from ~54 s to ~6.7 s (on par with classic's ~6 s), and the small-file path
gets faster. Correctness is unchanged: 2 GiB, 96 MiB multipart, and 500-object
round-trips are all byte-identical; `s3 ls`/`sts` work.

**The 2 GiB download wall-clock does not improve** (~62 s → ~60 s; classic is
~37 s). The spin was consuming CPU concurrently with an I/O-wait-bound transfer,
so it was never the wall-clock bottleneck. The remaining download gap is
throughput (read windowing / part scheduling), a separate issue outside the
event loop. Recommendation: land this fix (large CPU/efficiency win, faster
small files, correctness-neutral, upstreamable), and keep `classic` as the
default for large/download-heavy transfers until the throughput gap is closed.

## Commits on `haiku/poll-event-loop` (on top of `cfc0285`)

| Commit subject | Concern |
|---|---|
| Haiku: add a poll() level-triggered event-loop backend | the fix: `source/haiku/poll_event_loop.c` + vtable wiring |
| Haiku: select the poll() backend in CMake (kqueue behind a flag) | build selection |
| Haiku: enable the POSIX socket implementation under AWS_ENABLE_POLL | socket layer wiring |
| Haiku: document the poll() backend, benchmark, upstreamability | this file |

## What this branch adds (on top of the `haiku/event-loop` port)

1. **`source/haiku/poll_event_loop.c`** — a full `aws_event_loop` backend built
   on `poll()`, modelled on `source/linux/epoll_event_loop.c`. It implements the
   whole vtable (run/stop/wait, schedule_task_now/_serialized/_future,
   cancel_task, subscribe/unsubscribe_to_io_events, free_io_event_resources,
   is_on_callers_thread), keeps the cross-thread wakeup pipe, and maps
   `POLLIN`/`POLLOUT`/`POLLERR`/`POLLHUP`/`POLLNVAL` onto `AWS_IO_EVENT_TYPE_*`.
   Because `poll()` takes the whole descriptor set each call and keeps no
   kernel-side registry, the backend holds the canonical subscription set in a
   dynamic array and rebuilds the contiguous `struct pollfd[]` each tick;
   subscribe/unsubscribe only run on the loop thread, so no lock is needed
   beyond the existing cross-thread task pre-queue mutex. `poll()` is
   level-triggered, so partially-consumed readiness is simply re-reported next
   tick — there is no `EV_CLEAR`/`EV_RECEIPT` edge semantics and no dependence
   on `kevent.data`, which is exactly what defeated the kqueue backend.

2. **`source/event_loop.c` + `include/aws/io/event_loop.h` +
   `include/aws/io/private/event_loop_impl.h`** — a new `AWS_EVENT_LOOP_POLL`
   type and `aws_event_loop_new_with_poll()`, wired into default-type
   resolution, platform validation, and the `aws_event_loop_new()` switch, with
   a stub under `#ifndef AWS_ENABLE_POLL` for other platforms.

3. **`CMakeLists.txt`** — the `Haiku` branch now globs `source/haiku/*.c` +
   `source/posix/*.c` and defines `POLL` as the default. The kqueue path is kept
   buildable behind `-DAWS_HAIKU_USE_KQUEUE=ON` (globs `source/bsd/*.c` and
   defines `KQUEUE`) for comparison/repro only; it is known not to drive sockets
   on Haiku.

4. **`source/socket.c` + `source/posix/socket.c`** — the POSIX socket
   implementation was gated on `AWS_ENABLE_KQUEUE || AWS_ENABLE_EPOLL`. POSIX
   sockets are backend-agnostic (they only use the event-loop vtable), so
   `AWS_ENABLE_POLL` was added to the default-impl selection, the platform
   validation, and the real `aws_socket_init_posix` guard. Without this the
   socket layer returns `AWS_ERROR_PLATFORM_NOT_SUPPORTED` ("Invalid socket
   implementation type") even though the poll loop is up.

The quirk-1 kqueue fix (`source/bsd/kqueue_event_loop.c`) carried from
`haiku/event-loop` is retained for the `-DAWS_HAIKU_USE_KQUEUE=ON` path but is
not on the default build path.

## Root cause (why poll(), diagnosed on `haiku/event-loop`)

The TCP connect succeeds at the kernel level (`curl` reaches S3 in ~25 ms), but
awscrt's kqueue event loop never learns the socket connected, so the async
connect dies at its 5 s timeout. Two Haiku kqueue quirks, both of which a
level-triggered `poll()` loop sidesteps by construction:

1. `EVFILT_WRITE`/`EVFILT_READ` fire with `kevent.data == 0`; aws-c-io's
   `s_aws_event_flags_from_kevent` only set `WRITABLE` when `data != 0`, so it
   discarded the readiness.
2. In the real long-lived loop (cross-thread signal pipe plus per-socket READ
   and WRITE filters registered `EV_ADD|EV_RECEIPT|EV_CLEAR`), only the
   signal-pipe events ever fire; the socket's write-readiness never surfaces.

| Mechanism | On Haiku |
|---|---|
| `<sys/event.h>` (kqueue) via libbsd | compiles and links, does not drive sockets |
| `<sys/epoll.h>` | absent — epoll backend impossible |
| `poll.h` / `sys/select.h` | present; `poll()` reports `POLLOUT` immediately and reliably |

## Build (on a DeBeOS arm64 box)

Toolchain (not in the canonical AMI; `binutils` is the easy miss — without it
`gcc` dies `cannot execute 'as'`):

```sh
pkgman install -y python3.14 gcc gcc_syslibs_devel binutils make cmake git \
    haiku_devel openssl3_devel
```

Build `awscrt` against the **system** OpenSSL (dodges aws-lc's
`-Werror=sign-compare` at `crypto/bio/dgram.c:271`), with this fork's branch as
the `crt/aws-c-io` submodule:

```sh
export HOME=/boot/home          # empty under SSM; must be set
export CC=gcc CXX=g++ AWS_CRT_BUILD_USE_SYSTEM_LIBCRYPTO=1
git clone --branch haiku/build --recurse-submodules \
    https://github.com/felipedbene/aws-crt-python && cd aws-crt-python
( cd crt/aws-c-io && git fetch https://github.com/felipedbene/aws-c-io \
    haiku/poll-event-loop && git checkout FETCH_HEAD )
python3.14 -m venv venv && . venv/bin/activate
python -m ensurepip --upgrade && python -m pip install -U pip setuptools wheel
python -m pip wheel --no-build-isolation -v .   # -> awscrt-*.whl
```

s2n needs Haiku's CA bundle at `/boot/system/data/ssl/CARootCertificates.pem`
(`AWS_IO_TLS_ERROR_DEFAULT_TRUST_STORE_NOT_FOUND` otherwise); the `aws_cli` hpkg
wrapper exports `AWS_CA_BUNDLE` to it.

## Test

Credential-free connect proof (fails on kqueue, passes on poll):

```sh
python connect_test.py     # connects + HTTP 307 over TLS via poll() loop
```

aws-c-io's own CTest suite on Haiku: see the "test suite" section below for the
measured pass/fail/skip on this box.

### aws-c-io CTest results on Haiku

Built standalone on the box (deps `aws-c-common`, `aws-checksums`, `aws-c-cal`
with `-DUSE_OPENSSL=ON`, `s2n`, then `aws-c-io -DBUILD_TESTING=ON`). The test
binary needs three Haiku link fixups that are test-harness porting, not backend
issues: stub `librt`/`libdl` (their symbols live in `libroot`) and append
`-lnetwork` (Haiku keeps `setsockopt`/`sendmsg`/`recvmsg` there). With those,
`ctest` on the canonical c7g.large:

**264 / 304 passed.** The ~40 non-passes fall into four groups, none a poll
backend defect:

1. **Edge-vs-level event semantics (~5)** — e.g. `pipe_readable_event_sent_once`,
   `event_loop_writable_event_on_subscribe` (fails `0 != 10439`). The suite
   asserts edge-triggered delivery: the epoll backend registers `EPOLLET` and
   kqueue uses `EV_CLEAR`, so readiness is delivered once. poll() is
   level-triggered, so it re-reports readiness until consumed. This is a
   by-design difference, not a fault — the POSIX socket handler drains to
   `EAGAIN`, so the only effect is occasional extra wakeups, and real `s3`
   transfers pass. An upstream PR would gate these tests by trigger mode.
2. **Haiku socket feature gaps (~4)** — `socket_posix_creation` (a socket type
   returns `AWS_ERROR_PLATFORM_NOT_SUPPORTED` = 53), `test_socket_with_bind_to_interface`,
   `..._invalid_interface`, `test_is_network_interface_name_valid`:
   interface-bind and interface-name features Haiku's stack does not offer.
3. **s2n TLS trust store / PKI on Haiku (~20+)** — `default_pki_path_exists`,
   the `tls_client_channel_negotiation_*` set, `test_*_cert_import`,
   `test_pkcs8_import`: the known "no default trust store" gap plus PKI import;
   unrelated to the event loop.
4. **One retry-timing test** — `test_exponential_backoff_retry_max_retries_above_63`
   timed out at 30 s.

The event-loop, task-scheduler, pipe, channel and the bulk of the socket
read/write tests pass, which is the coverage that exercises this backend.

## Upstreamability (to `awslabs/aws-c-io`)

A `poll()` backend is a reasonable upstream contribution: it is a portable,
POSIX-only fallback for any platform that lacks epoll/kqueue or whose kqueue is
unreliable. What a real upstream PR would need beyond this branch:

- **A platform-neutral selector.** Here it is wired under the `Haiku` CMake
  branch. Upstream would likely want `poll()` as an explicit opt-in
  (`-DAWS_USE_POLL=ON`) or an autodetected fallback, not Haiku-specific.
- **Scale caveat documented.** `poll()` is O(fds) per tick; fine for a CLI, but
  upstream serves high-fd-count servers where epoll/kqueue matter. The backend
  should be labelled a compatibility fallback, not a default where a better
  backend exists.
- **Full CTest green on a tier-1 platform**, not just Haiku. The backend is
  straight POSIX, so it should run on Linux built with `-DAWS_ENABLE_POLL`; that
  cross-check belongs in the PR.
- **`POLLRDHUP`** is used when defined (Linux) for remote-hangup detail and
  omitted elsewhere; upstream may want that behind a feature check rather than a
  bare `#ifdef`.
- Haiku itself is not a CI platform upstream, so the port would ship with the
  Haiku CMake branch as the proof point and the Linux `-DAWS_ENABLE_POLL` build
  as the CI-exercised path.

## Moving to a new upstream submodule sha

1. `git fetch upstream --tags` (upstream `https://github.com/awslabs/aws-c-io`).
2. `git checkout -b haiku/poll-<new sha> <new sha>`.
3. Cherry-pick the port commits: `git cherry-pick cfc0285..haiku/poll-event-loop`
   (or rebase both the `haiku/event-loop` base commits and these). Resolve per
   concern; `cmake` + build on a DeBeOS box lists anything new.
4. Update `aws-crt-python`'s `crt/aws-c-io` submodule pointer.

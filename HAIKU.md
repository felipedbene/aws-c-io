# aws-c-io for Haiku (DeBeOS) on arm64

This fork holds the Haiku/arm64 port of aws-c-io, the socket + event-loop layer
under [aws-crt-python](https://github.com/felipedbene/aws-crt-python) (`awscrt`),
which the official AWS CLI v2 CRT transfer client uses for `s3 cp`/`sync`. The
port runs on [DeBeOS](https://github.com/felipedbene/Haiku-Graviton) (Haiku on
AWS Graviton). Same convention as the SSM agent fork
(`felipedbene/amazon-ssm-agent`).

- **Branch `haiku/event-loop`**: the upstream submodule commit `awscrt` pins,
  plus the port, split one commit per concern. Each commit links the
  [Haiku-Graviton](https://github.com/felipedbene/Haiku-Graviton) issue it came
  from (#1190).
- Forked (pinned) from upstream `awslabs/aws-c-io` commit
  **`250131216fd52930cee06f15d52463ca96d017cd`** — the exact submodule sha that
  `aws-crt-python` HEAD (`df2820b67f21289c34461d7bfb85cd195f280bc9`) vendors at
  `crt/aws-c-io`.
- **`main`** tracks upstream, untouched.

Only the port's files differ from upstream:
`git diff 250131216..haiku/event-loop`. This file is the one addition.

## Status (Haiku-Graviton #1190, first iteration 2026-12-14)

awscrt now **builds** and imports on Haiku. The CRT transfer client does **not
connect yet** — tracked here. The packaged fallback is
`preferred_transfer_client=classic` (botocore/OS sockets), which works.

## Commits on `haiku/event-loop`

| Commit subject | Concern |
|---|---|
| Haiku: add a platform branch so aws-c-io builds (kqueue backend, drop per-socket TCP_KEEP* tuning) | build enablement |
| Haiku: treat kqueue EVFILT_READ/WRITE as readiness regardless of kevent.data | event delivery (bug 1) |

## What the port changes

1. **`CMakeLists.txt`** — upstream has no `Haiku` branch in the platform
   if-chain, so `EVENT_LOOP_DEFINES` ends empty and configure dies at
   `CMakeLists.txt:216` *"Event Loop is not setup on the platform."* Added a
   `CMAKE_SYSTEM_NAME STREQUAL "Haiku"` branch mirroring the BSD one: build
   `source/bsd/*.c` + `source/posix/*.c`, select the `KQUEUE` backend (Haiku
   ships `<sys/event.h>` via libbsd), `USE_S2N ON`.

2. **`source/posix/socket.c`** — `TCP_KEEPIDLE`/`TCP_KEEPINTVL`/`TCP_KEEPCNT`
   are undefined on Haiku, so the keep-alive tuning block at `socket.c:1487`
   fails to compile. Excluded Haiku from that block (same as `__OpenBSD__`).
   `SO_KEEPALIVE` itself is still set; only the per-socket interval/count tuning
   is skipped.

3. **`source/bsd/kqueue_event_loop.c`** — `s_aws_event_flags_from_kevent()` only
   sets `AWS_IO_EVENT_TYPE_READABLE`/`WRITABLE` when `kevent->data != 0`
   (BSD/macOS put byte count / send-buffer space there). Haiku's kqueue delivers
   the EVFILT_READ/WRITE event with `data == 0`, so the gate dropped every
   readiness event. On Haiku, treat the event itself as the readiness signal.
   **Necessary but not sufficient** — see below.

## Root cause of the CRT failure (diagnosed, not yet fixed)

`aws s3 cp`/`sync` under the default (`auto`) CRT transfer client fail with
`AWS_IO_SOCKET_NOT_CONNECTED` / `AWS_IO_SOCKET_TIMEOUT`. The TCP connect itself
succeeds at the kernel level (curl to the same S3 endpoint connects in ~25 ms);
the failure is that awscrt's **kqueue event loop never learns the socket is
connected**, so the async connect times out after 5 s.

Evidence gathered on a canonical DeBeOS c7g.large
(`graviton/evidence/1190/` and the run notes):

- A standalone C probe (`evloop_probe*.c`) shows Haiku's kqueue **does** fire
  EVFILT_WRITE for a connecting socket, but with `kevent.data == 0` — hence
  fix 3 above.
- With fix 3 in the built `awscrt`, an isolated single-socket repro still is
  not enough: in aws-c-io's **real** long-lived event loop (one kqueue holding
  the cross-thread signal pipe plus each socket's EVFILT_READ+EVFILT_WRITE,
  added with `EV_ADD|EV_RECEIPT|EV_CLEAR`), the only kevents that ever fire are
  the signal pipe; the socket's write-readiness is never surfaced to the loop,
  so connect completion is never detected.
- A `poll()` probe on the identical socket reports `POLLOUT` immediately and
  reliably. Haiku's network stack drives `select()`/`poll()` correctly (that is
  what curl uses); its libbsd kqueue is the weak link for aws-c-io's usage
  pattern.

## Port plan (next iteration)

Preferred: add a **`poll()`-based event-loop backend** for Haiku
(`source/haiku/poll_event_loop.c`), selected by the CMake Haiku branch instead
of `KQUEUE`, modelled on `source/linux/epoll_event_loop.c` (level-triggered, no
`EV_CLEAR`/`EV_RECEIPT`/`kevent.data` dependence). This sidesteps every Haiku
kqueue quirk and matches how the stack already drives sockets. Keep fix 3 only
if the kqueue backend is retained for any reason.

Fallback already in hand: ship aws-cli v2 on Haiku with
`preferred_transfer_client=classic`; the classic (botocore) path uses OS
sockets and passes the full verb list (measured in the spike:
`s3 sync` of 500 files 3.46 s up / 3.65 s down, vs debeos-aws 24.6 s / 35.0 s).

## Build (on a DeBeOS arm64 box)

The box needs a toolchain that is **not** in the canonical AMI:

```sh
pkgman install -y python3.14 gcc gcc_syslibs_devel binutils make cmake git \
    haiku_devel openssl3_devel
```

`binutils` is easy to miss: without it `gcc` dies with
`cannot execute 'as'`. Build `awscrt` against the **system** OpenSSL (dodges
aws-lc's `-Werror=sign-compare` at `crypto/bio/dgram.c:271`):

```sh
export HOME=/boot/home          # empty under SSM; must be set
export CC=gcc CXX=g++ AWS_CRT_BUILD_USE_SYSTEM_LIBCRYPTO=1
python3.14 -m venv venv && . venv/bin/activate
python -m ensurepip --upgrade && python -m pip install -U pip setuptools wheel
python -m pip install --no-build-isolation -v .   # from an aws-crt-python checkout
```

Two fixes live in the **aws-crt-python** fork, not here: the Haiku branch's
`setup.py` must not link `-lrt` (Haiku has no librt; functions are in libroot),
and s2n needs Haiku's CA bundle at `/boot/system/data/ssl/CARootCertificates.pem`
(`AWS_IO_TLS_ERROR_DEFAULT_TRUST_STORE_NOT_FOUND` otherwise).

## Test

```sh
# connection-layer repro (no credentials needed; failure is at connect time)
python repro_crt.py        # expect: CRT FAILS until the poll backend lands
```

A full `aws s3 cp` A/B (CRT vs classic) needs aws-cli v2 built on the box; the
classic path is the current working baseline.

## Moving to a new upstream submodule sha

1. `git fetch upstream --tags` (upstream `https://github.com/awslabs/aws-c-io`).
2. `git checkout -b haiku/<new sha> <new sha>`.
3. Cherry-pick the port commits: `git cherry-pick 250131216..haiku/event-loop`.
   Resolve per concern. `cmake` + build on a DeBeOS box lists anything new.
4. Update `aws-crt-python`'s `crt/aws-c-io` submodule pointer to the new tip.

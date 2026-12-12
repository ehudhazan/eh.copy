# eh.Copy (`ehcopy`)

A blazing-fast, portable, zero-install file copy tool written in **Rust** for **Linux x64** (static musl — runs on Ubuntu, RHEL, Alpine, `distroless/static`, and `scratch`) and **Windows x64** (`ehcopy.exe`).

## Features

- **Zero-Install Portability:** Single static binary with zero runtime dependencies (no OpenSSL, no `glibc`, no `ncurses`, no SQLite C libs).
- **Streaming Start-Immediately Engine:** Copying starts within milliseconds without waiting for a full upfront directory scan; a bounded streaming queue automatically throttles folder-listing I/O when copy workers are busy.
- **Stop-All & Resume-Later (`--resume`):** Persistent ACID checkpoint journal (`<state_dir>/checkpoint.redb`) records completed files so you can stop cleanly at any time (`Ctrl-C` or TUI `[s]`) and resume later without re-copying finished files.
- **Standalone, Client-Server & S3 Destinations:** Local topology-aware copying (`copy_file_range` / `fallocate` fast paths, same-disk sequential burst mode), QUIC + TLS 1.3 Client-Server mode with one-time token pairing, and pure-Rust **S3 & S3-compatible** uploads (`s3://bucket/prefix` for AWS S3, MinIO, Cloudflare R2, Ceph, etc. with automatic multipart uploads and zero C/OpenSSL deps).
- **Dynamic Parallel Lanes:** Both QUIC Client-Server (multiplexed bidirectional streams) and Standalone local copies dynamically scale parallel in-flight lanes (`2`–`32`) from your live RAM & CPU limits — raising limits in `[l]` immediately unlocks more concurrent transfers.
- **3-Tier Smart Compression:** Extension fast-path, magic-byte sniffing, and adaptive first-chunk trial. Originally compressed files (`.zip`, `.zst`, `.gz`, `.jpg`, `.mp4`, etc.) are sent `RAW` untouched; compressible small files pack into Zstd micro-batches and large files stream with LZ4/Zstd chunks.
- **Unified Resource Governors & Schedules:** Deterministic RAM Buffer Slab Pool, async Token-Bucket bandwidth cap, bounded `rayon` CPU governor, automatic Linux cgroup v2 ceilings, and dual-clock daily/overnight time-window schedules (`ehcopy.toml`).
- **Windows-Safe Batch Lists (`--batch`):** Ingest hundreds or thousands of `SRC TRG` pairs (files, folders, UNC paths, or `ehcopy://` targets) without POSIX backslash corruption.
- **Resilient Issue Manifests (`--manifest`):** Never halts on locked/conflicting files — writes a plain-text TSV manifest that you can edit and re-run cleanly.
- **Live Attachable TUI, Progress Logs & Headless JSON:** Immediate-mode `ratatui` dashboard with `SERVER`/`CLIENT`/`LOCAL` role badges, full-width throughput sparkline with peak MB/s, live Active Transfers (lane, codec, savings), all active copy settings (`SYNC`, `VERIFY`, `PRESERVE-META`, `RESUME`, `LINKS`, `Max Lanes`, `Chunk`), `attach` / detach over local IPC, 1 Hz plain-text progress logs (`--no-tui` / non-TTY), and `--json` NDJSON streaming.

---

## Live TUI Screenshots

### Main Dashboard (Dual Clocks, Throughput Sparkline, Progress & Resource Governor)
![eh.Copy Live TUI Dashboard](docs/screenshots/tui-dashboard.png)

### Streaming Start-Immediately Mode (Copying While Background Scanner Runs)
![eh.Copy Streaming Dashboard](docs/screenshots/tui-streaming.png)

### Live Resource Limits Editor (`[l]` Hotkey)
![eh.Copy Live Limits Modal](docs/screenshots/tui-limits-modal.png)

### Issues & Retry Queue Pane (`[e]` Hotkey)
![eh.Copy Issues Pane](docs/screenshots/tui-issues-pane.png)

---

## Building from Source

```bash
# Development build & full workspace test suite
cargo test --workspace

# Static Linux x64 binary (musl)
RUSTFLAGS="-C target-feature=+crt-static" \
  cargo build --release --target x86_64-unknown-linux-musl -p ehc-cli

# Windows x64 binary (on Windows with MSVC)
cargo build --release --target x86_64-pc-windows-msvc -p ehc-cli

# Or cross-compile Windows x64 from Linux using Docker (messense/cargo-xwin)
docker run --rm -v "$(pwd):/io" -w /io messense/cargo-xwin:latest \
  cargo xwin build --release --target x86_64-pc-windows-msvc -p ehc-cli

# Minimal distroless Docker image (~8.8 MB), tagged with :latest and :yyyy.MM.dd.<commits_today>
./scripts/build-docker.sh          # build locally
./scripts/build-docker.sh --push   # build and push both tags to Docker Hub
```

---

## CLI Reference

Run `ehcopy --help` or `ehcopy <subcommand> --help` for built-in help at any time.

### Global Usage

```text
Usage: ehcopy <COMMAND>

Commands:
  copy    Copy a source file/directory to a local path or `ehcopy://host:port/subpath` server
  serve   Run a zero-install QUIC + TLS 1.3 receiver server
  run     Execute a multi-pair `--batch` SRC TRG list file or re-ingest an issue `--manifest`
  attach      Attach live TUI (or `--json` stream) to a running local/container ehcopy session
  checkpoint  Inspect completed files recorded in `<state_dir>/checkpoint.redb`
  help        Print this message or the help of the given subcommand(s)

Options:
  -h, --help     Print help
  -V, --version  Print version
```

---

### `ehcopy copy`

Copy a source file or directory to a local path, UNC path, or remote `ehcopy://` server.

```text
Usage: ehcopy copy [OPTIONS] <SRC> <DST>
```

| Argument / Option | Default | Description |
|---|---|---|
| `<SRC>` | *(required)* | Source file or directory path |
| `<DST>` | *(required)* | Local path, UNC path, `ehcopy://<HOST>:<PORT>/<SUBPATH>`, or `s3://<BUCKET>[/<PREFIX>]` |
| `--sync` | `false` | Skip files matching size + mtime (and BLAKE3 hash when `--verify` is set) |
| `--verify` | `false` | Verify every copied file/chunk end-to-end with BLAKE3 checksums |
| `--preserve-meta` | `false` | Preserve file modification times (mtime) and permissions |
| `--dereference-links` | `false` | Follow symlinks instead of recording them as `SKIPPED` |
| `--resume` | `false` | Resume a previously stopped session from `<state_dir>/checkpoint.redb` |
| `--token <PSK>` | — | Pairing token required for `ehcopy://` remote targets |
| `--s3-region <REGION>` | `AWS_REGION` / `us-east-1` | AWS region for `s3://` destinations |
| `--s3-endpoint <URL>` | `AWS_ENDPOINT_URL` | Custom S3-compatible endpoint URL (MinIO, R2, Ceph, etc.) |
| `--s3-profile <NAME>` | `AWS_PROFILE` / `default` | AWS profile from `~/.aws/credentials` & `~/.aws/config` |
| `--s3-path-style` | auto (`true` with custom endpoint) | Force path-style S3 URLs (`endpoint/bucket/key`) |
| `--s3-storage-class <CLASS>` | — | S3 storage class header (e.g. `STANDARD_IA`, `GLACIER`) |
| `--s3-part-size <SIZE>` | `8MB` | Multipart upload part size (min `5MB`) |
| `--s3-amz-apikey <KEY>` | `AMZ_APIKEY` | Header-based `amz-apikey` auth (skips AWS SigV4) |
| `--s3-amz-app-key <KEY>` | `AMZ_APP_KEY` | Header-based `amz-app-key` auth (pair with `--s3-amz-app-key-secret`) |
| `--s3-amz-app-key-secret <SECRET>` | `AMZ_APP_KEY_SECRET` | Header-based `amz-app-key-secret` auth |
| `--max-speed <RATE>` | config / unlimited | Throughput cap (e.g., `50MB/s`, `200MB/s`, `unlimited`) |
| `--max-ram <SIZE>` | config / `256MB` | Hard RAM cap for the Buffer Slab Pool (e.g., `256MB`, `512M`, `1GB`) |
| `--max-cpu <PERCENT>` | config / `80` | Hard CPU utilization cap percentage (e.g., `50%`, `80`) |
| `--state <DIR>` | `./.ehcopy-state` | State directory for `redb` spill index, IPC socket, and issue manifests |
| `--config <FILE>` | — | Path to TOML configuration file (limits & schedules) |
| `--json` | `false` | Emit headless NDJSON telemetry instead of launching the TUI |
| `--no-tui` | `false` | Disable interactive TUI even when stdout is a TTY |

**Examples:**
```bash
# Local copy with sync, BLAKE3 verification, and metadata preservation
ehcopy copy /data/src /mnt/backup/dst --sync --verify --preserve-meta

# Throttled local copy with explicit Speed, RAM, and CPU limits
ehcopy copy /data/src /mnt/backup/dst --max-speed 100MB/s --max-ram 256MB --max-cpu 50%

# Client-to-server copy over QUIC + TLS 1.3
ehcopy copy /data/src ehcopy://10.0.0.5:9000/backup/app --token EHC-A1B2-C3D4-E5F6

# Upload to AWS S3 (uses AWS_* env vars, ~/.aws/credentials, or [s3] in ehcopy.toml)
ehcopy copy /data/src s3://my-bucket/backup/app --sync --verify --preserve-meta

# Upload to an S3-compatible store (MinIO, Cloudflare R2, Ceph, etc.)
ehcopy copy /data/src s3://my-bucket/backup/app --s3-endpoint http://127.0.0.1:9000 --s3-region us-east-1

# Upload using `amz-apikey` or `amz-app-key` + `amz-app-key-secret` header auth
ehcopy copy /data/src s3://my-bucket/backup/app --s3-endpoint https://s3-gw.example.com --s3-amz-apikey "$AMZ_APIKEY"
ehcopy copy /data/src s3://my-bucket/backup/app --s3-endpoint https://s3-gw.example.com --s3-amz-app-key "$AMZ_APP_KEY" --s3-amz-app-key-secret "$AMZ_APP_KEY_SECRET"

# Stop cleanly anytime (Ctrl-C or TUI [s]) and resume later from the checkpoint
ehcopy copy /data/src /mnt/backup/dst --resume --state /var/tmp/ehcopy-state

# Headless automation with NDJSON output
ehcopy copy /data/src /mnt/backup/dst --json --state /var/tmp/ehcopy-state
```

---

### `ehcopy serve`

Start a zero-install QUIC + TLS 1.3 receiver server. If `--token` is omitted, a random one-time pairing token is generated and printed on startup.

```text
Usage: ehcopy serve [OPTIONS] --root <DIR>
```

| Option | Default | Description |
|---|---|---|
| `--listen <ADDR:PORT>` | `0.0.0.0:9000` | UDP address and port for the QUIC listener |
| `--root <DIR>` | *(required)* | Root directory under which all received files are stored |
| `--token <PSK>` | *(auto-generated)* | Pre-shared pairing token for authenticating clients |
| `--max-speed <RATE>` | config / unlimited | Hard local throughput ceiling |
| `--max-ram <SIZE>` | config / `256MB` | Hard local RAM ceiling remote peers cannot exceed |
| `--max-cpu <PERCENT>` | config / `80` | Hard local CPU ceiling remote peers cannot exceed |
| `--state <DIR>` | `./.ehcopy-state` | State directory for local IPC socket (`ehcopy.sock`) |
| `--config <FILE>` | — | Optional TOML config file (limits & schedules) |
| `--json` | `false` | Print server startup metadata as JSON |

**Examples:**
```bash
# Start server with auto-generated pairing token
ehcopy serve --listen 0.0.0.0:9000 --root /mnt/backup

# Start server with explicit token and hard local safety ceilings
ehcopy serve --listen 0.0.0.0:9000 --root /mnt/backup \
  --token MY-SECRET-TOKEN --max-ram 512M --max-cpu 50% --state /state
```

---

### `ehcopy run`

Execute a multi-pair `--batch` `SRC TRG` file or re-ingest an issue `--manifest` TSV file under one unified session and resource governor.

```text
Usage: ehcopy run [OPTIONS] <--batch <FILE> | --manifest <FILE>>
```

| Option | Default | Description |
|---|---|---|
| `--batch <FILE>` | — | Plain-text `SRC TRG` pair list file (conflicts with `--manifest`) |
| `--manifest <FILE>` | — | Re-ingestible TSV issue manifest (conflicts with `--batch`) |
| `--token <PSK>` | — | Pairing token for any `ehcopy://` remote targets in the file |
| `--s3-*` | — | Same S3 options as `ehcopy copy` (`--s3-region`, `--s3-endpoint`, `--s3-profile`, `--s3-path-style`, `--s3-storage-class`, `--s3-part-size`, `--s3-amz-apikey`, `--s3-amz-app-key`, `--s3-amz-app-key-secret`) |
| `--sync` | `false` | Skip unchanged files |
| `--verify` | `false` | End-to-end BLAKE3 verification |
| `--preserve-meta` | `false` | Preserve mtime and permissions |
| `--dereference-links` | `false` | Follow symlinks |
| `--resume` | `false` | Resume a previously stopped batch/manifest session from `<state_dir>/checkpoint.redb` |
| `--max-speed <RATE>` | config / unlimited | Maximum throughput cap |
| `--max-ram <SIZE>` | config / `256MB` | Hard RAM slab pool cap |
| `--max-cpu <PERCENT>` | config / `80` | Hard CPU utilization cap |
| `--state <DIR>` | `./.ehcopy-state` | State directory for `redb` spill index, IPC socket, and manifests |
| `--config <FILE>` | — | Optional TOML config file |
| `--json` | `false` | Headless NDJSON telemetry output |
| `--no-tui` | `false` | Disable interactive TUI |

**Examples:**
```bash
# Run a batch list file with schedule config
ehcopy run --batch jobs.txt --sync --verify --config ehcopy.example.toml

# Run a batch list containing remote ehcopy:// targets
ehcopy run --batch jobs.txt --token EHC-A1B2-C3D4-E5F6 --state /state

# Re-run failed/locked/renamed items from a generated manifest
ehcopy run --manifest ./.ehcopy-state/ehcopy-issues-20261211-1415.txt --sync
```

---

### `ehcopy attach`

Attach the live TUI (or stream `--json` telemetry) to a running local or containerized `ehcopy` job/server via local IPC.

```text
Usage: ehcopy attach [OPTIONS]
```

| Option | Default | Description |
|---|---|---|
| `--state <DIR>` | `./.ehcopy-state` | State directory containing the active IPC socket / Named Pipe |
| `--json` | `false` | Stream live NDJSON telemetry to stdout instead of launching the TUI |

**Examples:**
```bash
# Attach live interactive TUI
ehcopy attach --state /state

# Stream NDJSON telemetry from a running session
ehcopy attach --state /state --json
```

---

### `ehcopy checkpoint`

Inspect completed files recorded in `<state_dir>/checkpoint.redb` (read-only, safe on Linux, Windows, and Docker).

```text
Usage: ehcopy checkpoint [OPTIONS]
```

| Option | Default | Description |
|---|---|---|
| `--state <DIR>` | `./.ehcopy-state` | State directory containing `checkpoint.redb` |
| `--limit <N>` | `50` (all in `--json`) | Max entries to display (`0` = show all) |
| `--filter <TEXT>` | — | Only show entries whose source or destination contains `<TEXT>` |
| `--summary` | `false` | Print only file count and total bytes |
| `--json` | `false` | Emit entries (or summary) as NDJSON |

**Examples:**
```bash
# Show checkpoint summary and first 50 entries
ehcopy checkpoint --state ./state

# Show all matching entries
ehcopy checkpoint --state ./state --filter .log --limit 0

# Dump all entries as NDJSON
ehcopy checkpoint --state ./state --json
```

---

## Batch `SRC TRG` File Format

The batch parser is **Windows-safe** (it never treats `\` as an escape character), strips UTF-8 BOM, supports both CRLF and LF, skips blank lines and `#` comments, and logs malformed lines as `MANUAL` issues without aborting valid entries:

```text
# Comments and blank lines are ignored
"C:\src path\folder A" "D:\trg path\folder A"
C:\simple\file1.bin D:\backup\file1.bin
"\\fileserver\share\my docs" "E:\archive\my docs"
/data/logs/app.log /mnt/backup/logs/app.log
"/data/with spaces/dir" ehcopy://10.0.0.5:9000/backup/dir
"/data/with spaces/dir" s3://my-bucket/backup/dir
```

---

## S3 & S3-Compatible Destinations (`s3://`)

`ehcopy` includes a lightweight, pure-Rust S3 upload engine (`reqwest` + `rustls`/`ring` + SigV4, zero OpenSSL/C dependencies) supporting **AWS S3**, **MinIO**, **Cloudflare R2**, **DigitalOcean Spaces**, **Ceph**, **Backblaze B2**, and custom S3 gateways.

### Authentication Modes (in Precedence Order)

1. **`amz-apikey` header auth** *(skips AWS SigV4)*:
   - CLI: `--s3-amz-apikey <KEY>` or env: `AMZ_APIKEY`
   - Sends `amz-apikey: <KEY>` on every S3 HTTP request.
2. **`amz-app-key` + `amz-app-key-secret` header auth** *(skips AWS SigV4)*:
   - CLI: `--s3-amz-app-key <KEY> --s3-amz-app-key-secret <SECRET>` or env: `AMZ_APP_KEY` + `AMZ_APP_KEY_SECRET`
   - Sends `amz-app-key` and `amz-app-key-secret` headers on every S3 HTTP request.
3. **Standard AWS SigV4**:
   - Environment variables: `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN`, `AWS_REGION` / `AWS_DEFAULT_REGION`, `AWS_ENDPOINT_URL_S3` / `AWS_ENDPOINT_URL`, `AWS_PROFILE`
   - `[s3]` section in `ehcopy.toml` (see [ehcopy.example.toml](ehcopy.example.toml))
   - Shared AWS files: `~/.aws/credentials` and `~/.aws/config` (profile selectable via `--s3-profile` or `AWS_PROFILE`)

### Behavior Notes

- **Multipart Uploads:** Files larger than `--s3-part-size` (default `8MB`, min `5MB`) automatically use S3 Multipart Upload with RAM slab-pool caps, speed throttling, and automatic abort on error or clean stop (`Ctrl+C` / `[s]`).
- **Path-Style URLs:** Automatically enabled when `--s3-endpoint` (or `AWS_ENDPOINT_URL`) is set; virtual-hosted style is used for standard AWS S3 unless `--s3-path-style` is passed.
- **`--sync`, `--verify`, `--preserve-meta`, `--resume`:** `--sync` issues `HEAD` requests to skip unchanged objects; `--verify` stores and checks `x-amz-meta-ehcopy-blake3` (in addition to SigV4 SHA-256 payload hashes); `--preserve-meta` stores `x-amz-meta-mtime` and `x-amz-meta-mode`; `--resume` skips completed uploads from `<state_dir>/checkpoint.redb`.

---

## Schedule & Resource Config (`ehcopy.toml`)

See [ehcopy.example.toml](ehcopy.example.toml) for a ready-to-use template supporting daily and overnight wrap-around time windows (`20:00`–`08:00`) and `source` / `target` / `strictest` clock evaluation:

```toml
[defaults]
max_speed = "50MB/s"
max_ram = "256MB"
max_cpu_percent = 50
schedule_clock = "strictest" # "source" | "target" | "strictest"

[[schedule]]
name = "afternoon-burst"
start = "14:00"
end = "16:00"
max_speed = "200MB/s"
max_ram = "512MB"
max_cpu_percent = 80

[[schedule]]
name = "overnight-full"
start = "20:00"
end = "08:00"
max_speed = "unlimited"
max_ram = "1GB"
max_cpu_percent = 95
```

---

## Live TUI Dashboard & Hotkeys

The TUI displays:
- **Status bar:** Role badge (`SERVER` / `CLIENT` / `LOCAL`), active connections/scanning/paused state, dual live clocks (`SRC` & `DST`), and active schedule profile.
- **Throughput chart:** Full-width left-aligned sparkline with current and peak MB/s.
- **Progress bar:** Real synced totals (`copied / total`, files, folders, files/s, ETA) on both client and server.
- **Resource Governor & Settings:** Speed/RAM/CPU caps, live `Max Lanes`, and color-coded badges for `[SYNC]`, `[VERIFY]`, `[PRESERVE-META]`, `[RESUME]`, `[LINKS]` (`FOLLOW`/`SKIP`), and `Chunk` size.
- **Transfer Totals & Compression:** Wire vs Raw bytes, compression ratio & % saved, compressed/raw frame counts, active `Small`/`Large` lane workers, and issue counters.
- **Active Transfers:** Live parallel files & micro-batches in flight with lane (`[LARGE]`/`[BATCH]`/`[SMALL]`), codec (`[LZ4]`/`[ZSTD]`/`[RAW]`), per-item progress %, and compression savings.

| Key | Action |
|---|---|
| `p` | Pause / Resume transfer |
| `l` | Open Live Resource Limits editor (`↑`/`↓` row, `←`/`→` unit/step, `Enter`/`0-9` edit value, `Esc` exit field edit, `a` apply) |
| `r` | Trigger retry queue for `RETRY` issues |
| `e` | Toggle Issues detail pane |
| `s` / `Ctrl+C` | Stop cleanly & save `checkpoint.redb` for `--resume` later (`Ctrl+C` detaches in `attach` mode) |
| `q` | On `attach`: detach & clear screen; on foreground `copy`/`run`: switch to live 1 Hz progress log mode |

---

## Docker Usage

The multi-stage [Dockerfile](Dockerfile) compiles a static `x86_64-unknown-linux-musl` binary onto `gcr.io/distroless/static-debian12` (`~8.8 MB` total image size).

Pre-built image on Docker Hub: **`ehudhazan/ehcopy:latest`**

### Pull or Build the Image

Images are tagged with both `:latest` and a date+commit version `:yyyy.MM.dd.<commits_today>` (e.g. `ehudhazan/ehcopy:2026.12.11.5`):

```bash
# Pull pre-built image from Docker Hub
docker pull ehudhazan/ehcopy:latest

# Or build locally with both :latest and :yyyy.MM.dd.<commits_today> tags
./scripts/build-docker.sh

# Build and push both tags to Docker Hub
./scripts/build-docker.sh --push
```

### Common Docker Flags Explained

- `-v <host_path>:<container_path>`: Required so the container can access files on your host (containers have an isolated filesystem).
- `--user "$(id -u):$(id -g)"`: Preserve host UID/GID ownership on copied files and state artifacts.
- `-it`: Attach an interactive terminal for the live TUI (`TERM=xterm-256color` is set as a default inside the image).
- `-e TZ="Asia/Jerusalem"` *(optional)*: Override the default UTC timezone so dual clocks and `ehcopy.toml` time-window schedules use your local wall-clock time.
- `-v /host/state:/state` *(optional for `serve`)*: Persist `redb` spill indexes, issue manifests, and the IPC socket (`ehcopy.sock`) on the host.
- `--network host` (or `-p 9000:9000/udp`): Expose the QUIC UDP port in Client-Server mode.

### Docker Run Examples

#### 1. Standalone Bind-Mount Copy with Live TUI
```bash
docker run --rm -it \
  --user "$(id -u):$(id -g)" \
  -v /data/src:/src:ro \
  -v /data/trg:/trg \
  -v /data/state:/state \
  ehudhazan/ehcopy:latest copy /src /trg --sync --verify --preserve-meta --state /state
```

#### 2. Headless Standalone Copy with Resource Caps & NDJSON Output
```bash
docker run --rm \
  --user "$(id -u):$(id -g)" \
  --memory 512m --cpus 2 \
  -v /data/src:/src:ro \
  -v /data/trg:/trg \
  -v /data/state:/state \
  ehudhazan/ehcopy:latest copy /src /trg --verify --max-speed 100MB/s --state /state --json
```
*(eh.Copy automatically reads cgroup v2 `memory.max` and `cpu.max` inside Docker to prevent OOM kills.)*

#### 3. Batch `SRC TRG` List File Copy
```bash
docker run --rm -it \
  --user "$(id -u):$(id -g)" \
  -v /data:/data \
  -v /data/state:/state \
  ehudhazan/ehcopy:latest run --batch /data/jobs.txt --sync --verify --state /state
```

#### 4. Re-Ingest an Issue Manifest
```bash
docker run --rm -it \
  --user "$(id -u):$(id -g)" \
  -v /data:/data \
  -v /data/state:/state \
  ehudhazan/ehcopy:latest run --manifest /state/ehcopy-issues-20261211-1415.txt --state /state
```

#### 5. Detached Receiver Server + Live TUI Attach
```bash
# Start detached QUIC+TLS receiver server (add -e TZ="Asia/Jerusalem" for local schedule clock)
docker run -d --name ehcopy-srv \
  --network host \
  --user "$(id -u):$(id -g)" \
  -e TZ="Asia/Jerusalem" \
  -v /data/trg:/trg \
  -v /data/state:/state \
  ehudhazan/ehcopy:latest serve --listen 0.0.0.0:9000 --root /trg --max-ram 512M --max-cpu 50% --state /state

# Check the generated one-time pairing token
docker logs ehcopy-srv

# Attach live TUI to the running container (press 'q' to detach without stopping the server)
docker exec -it ehcopy-srv /ehcopy attach --state /state

# Or stream live JSON telemetry from the running container
docker exec ehcopy-srv /ehcopy attach --state /state --json
```

#### 6. Send Files from a Dockerized Client to the Server
```bash
docker run --rm -it \
  --network host \
  --user "$(id -u):$(id -g)" \
  -v /data/src:/src:ro \
  -v /data/state:/state \
  ehudhazan/ehcopy:latest copy /src ehcopy://10.0.0.5:9000/backup --token EHC-A1B2-C3D4-E5F6 --state /state
```

#### 7. Upload to AWS S3 or an S3-Compatible Store
```bash
# AWS S3 with environment credentials
docker run --rm -it \
  --user "$(id -u):$(id -g)" \
  -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY -e AWS_REGION=us-east-1 \
  -v /data/src:/src:ro \
  -v /data/state:/state \
  ehudhazan/ehcopy:latest copy /src s3://my-bucket/backup --sync --verify --preserve-meta --state /state

# S3 gateway with amz-apikey or amz-app-key + amz-app-key-secret
docker run --rm -it \
  --user "$(id -u):$(id -g)" \
  -e AMZ_APIKEY \
  -v /data/src:/src:ro \
  -v /data/state:/state \
  ehudhazan/ehcopy:latest copy /src s3://my-bucket/backup --s3-endpoint https://s3-gw.example.com --state /state
```

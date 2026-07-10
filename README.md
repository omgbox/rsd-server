# RSD 10 ù Headless Torrent Streaming Server

A Go-based headless backend server for streaming video from torrents in real time.
Designed to be used with a Chrome extension that provides the player UI.

## Features

- **Instant streaming** ù stream video files directly from magnet links or `.torrent` URLs
- **HTTP range support** ù seek anywhere in a video while it is still downloading
- **Subtitle extraction** ù extracts embedded subtitle tracks to WebVTT via ffmpeg
- **API key management** ù master + user keys with 30-day expiry, admin panel at `/admin`
- **Automatic cleanup** ù evicts inactive torrents, removes stale files on a schedule
- **Dual HTTP + HTTPS** ù optional TLS for extensions that require secure media sources
- **Persistent metadata** ù LotusDB-backed cache survives restarts

## Quick start

### Prerequisites

- Go 1.24+
- ffmpeg and ffprobe on PATH

### Build and run

```
cd home_headless_api_key_rsd10
go build

REM HTTP only
rsd95 --port=3000

REM HTTP + HTTPS (for extensions with media-src https: CSP)
rsd95 --port=3000 --tls-port=3443 --tls-cert=cert.pem --tls-key=key.pem
```

No API key setup needed ù a random master key is auto-generated on startup and logged.
Set `RSD_API_KEY` env var to use a fixed key.

## API endpoints

All endpoints require an API key (`X-API-Key` header or `?api_key=` query param).

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/stream` | GET | Stream a video file (`?url=<magnet>&index=<n>`) |
| `/files` | GET | List files in a torrent |
| `/metadata` | GET | Get torrent metadata |
| `/status` | GET | Download progress, speed, peers |
| `/add` | GET | Add a magnet and get file list |
| `/fetch-torrent-url` | POST | Download a .torrent file by URL, return magnet |
| `/probe` | GET | Check for subtitle streams in a file |
| `/subtitles/extract` | GET | Start subtitle extraction |
| `/subtitles/status` | GET | Poll extraction progress |
| `/subtitles/download` | GET | Download extracted .vtt |
| `/cleanup-files` | GET | Trigger file cleanup (`?expire=5m`) |
| `/restart` | GET | Graceful server restart |
| `/extension/version` | GET | Server version (no auth) |
| `/user/api-key-status` | GET | Check key expiry |
| `/admin` | GET | Admin panel (master key required) |

### Admin endpoints (master key only)

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/admin/generate-user-key` | POST | Create a new user key |
| `/admin/revoke-user-key` | POST | Revoke a user key |
| `/admin/extend-user-key` | POST | Reset a key 30-day timer |
| `/admin/api/keys` | GET | List active keys (paginated) |

## Directory structure

```
home_headless_api_key_rsd10/
  main.go              Entry point, HTTP handlers, torrent client, cleanup
  admin/
    admin.go            Admin panel and API key CRUD
    admin.html          Admin web UI
  tasks/
    tasks.go            Async subtitle extraction tracker
  GEMINI.md             Developer docs
  go.mod / go.sum
```

## License

MIT

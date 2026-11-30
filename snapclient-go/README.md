# snapclient-go

Go Snapcast client with synchronized PCM, FLAC, and Opus playback over TCP and WebSocket. Playback uses malgo, the Go bindings for miniaudio. [malgo](https://github.com/gen2brain/malgo)

The FLAC decoder supports streams up to 31 bits per sample. PCM supports 16-, 24-, and 32-bit samples.

## Arch Linux dependencies

Install Go, GCC, and Make for the build. The module requires Go 1.27 or later and selects Go 1.27.4 when a toolchain upgrade is needed. GCC builds the bundled miniaudio backend through CGO. [go](https://archlinux.org/packages/extra/x86_64/go/) · [gcc](https://archlinux.org/packages/core/x86_64/gcc/) · [make](https://archlinux.org/packages/core/x86_64/make/)

```sh
sudo pacman -S --needed go gcc make
```

For direct ALSA playback, install `alsa-lib`. For playback through an existing PulseAudio server or PipeWire's PulseAudio service, install `libpulse`. Install `alsa-utils` if you use `--mixer hardware`, which invokes `amixer`. The headless mode can run with the build dependencies alone. [alsa-lib](https://archlinux.org/packages/extra/x86_64/alsa-lib/) · [libpulse](https://archlinux.org/packages/extra/x86_64/libpulse/) · [alsa-utils](https://archlinux.org/packages/extra/x86_64/alsa-utils/)

```sh
sudo pacman -S --needed alsa-lib
sudo pacman -S --needed libpulse
sudo pacman -S --needed alsa-utils
```

The Go tool downloads the protocol and codec modules listed in [go.mod](go.mod).

## Build and test

Build the release and run the test suite from this directory.

```sh
make release
make test
```

The release target writes `./snapclient-go` with Go symbol and debug tables stripped. Set `BINARY=/path/to/snapclient-go` to change the output path.

## Connect and play

```sh
./snapclient-go ws://10.0.0.226:1780
./snapclient-go tcp://10.0.0.226:1704
```

WebSocket URLs use the server's `/stream` endpoint. TCP defaults to port 1704 and WebSocket to 1780. If authentication is enabled, the URL can include `user[:password]@` before the host.

Use `--list` to see playback devices and `--soundcard` to select a device by index or name. Use `--latency` to compensate for additional output latency in milliseconds. Use `--hostID` and `--instance` to assign a stable identity when running multiple clients on one host.

Use the silent audio device to check streaming without speakers.

```sh
./snapclient-go --headless ws://10.0.0.226:1780
```

Stop with Ctrl+C. The final log reports how many audio frames the playout callback rendered. Run `./snapclient-go --help` for the full CLI.

## Track metadata

The client logs a `Now playing` entry when the server reports updated metadata for the stream assigned to the client's group. It displays the title, artist, album, duration, and URL, with an `Unknown …` label for each missing field. Durations use `MM:SS` under one hour and `HH:MM:SS` from one hour onward. It checks `Server.GetStatus` every three seconds over HTTP. For WebSocket streaming it uses the same host and port as the audio connection. For TCP streaming it uses the server host on HTTP port 1780. Configure a different control endpoint with `--metadata-url`, or disable polling with `--metadata-url=off`.

Credentials in the audio URL also apply to the default control endpoint. A custom metadata URL uses its own credentials when supplied. Audio playback continues if the control endpoint is unavailable or the stream has no track metadata.

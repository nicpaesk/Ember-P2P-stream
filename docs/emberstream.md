# EmberStream

EmberStream is a private Stremio addon for an unofficial fork of [Ember](https://github.com/untaimed18/Ember-P2P). [nicpaesk](https://github.com/nicpaesk/Ember-P2P-stream) maintains it independently of the Ember team.

Only the computer running emberd needs the fork. Use files you have permission to download and share. Ember is a peer-to-peer client and can upload the parts it receives.

## Install on a Linux server

The portable archive targets x86-64 Linux. The server is statically linked with musl. The launcher uses Bash, core utilities, sed and /proc. Outbound HTTPS uses the host's CA trust. No build tools, package installation or system service are needed. Check `BUILD` for the packaged source commit and `NOTICES.txt` for licenses.

Upload the archive and its adjacent .sha256 file to your home directory. On Whatbox, create a **Managed Link** to **HTTP on 127.0.0.1 port 4712**. Choose an available port on your server and use that same port below. Use its public HTTPS origin without a trailing manifest or token. An ordinary HTTPS reverse proxy works too. Preserve Range and status headers, disable proxy caching and buffering, allow a read timeout longer than the wait below, and suppress URL logging. If using a URL prefix, strip it before forwarding. The link needs to work without interactive proxy login. Never proxy port 4711.

```bash
cd "$HOME"
sha256sum -c emberstream-linux-x86_64.tar.gz.sha256
tar -xzf emberstream-linux-x86_64.tar.gz
cd emberstream
./emberstream init https://link.example.invalid 4712 4711
./start.sh
./status.sh
cat "$HOME/.local/share/emberstream/emberd-setup-code"
./emberstream manifest
```

Replace the example URL. The two optional arguments are the addon and admin ports, in that order. The setup code is only needed before the first password is set. Use a private terminal. Run this on your computer and leave the connection open while using the Web UI at http://127.0.0.1:4711.

```bash
ssh -N -L 127.0.0.1:4711:127.0.0.1:4711 USER@SERVER
```

Sign in with the setup code, choose a password and check Settings → Network. Confirm the networks you want are enabled and connected, and check the eD2K server list and Kad bootstrap. Configure the peer ports your host permits. The defaults are 4662 TCP for peers, 4672 UDP for Kad and Ember, and 4662 UDP for QUIC relays. A Managed Link handles HTTP only. Firewalled peers, Low ID, an empty routing table or an unreachable source can delay or prevent a transfer. The connection doctor in the Web UI helps diagnose this.

## Watch in Stremio

Paste the private manifest URL into Stremio's addon search or install-by-URL field and choose Install. Its shape is `https://link.example.invalid/<private-key>/manifest.json`. Treat the URL like a password. It grants search, playback, downloading and potential disk usage. Stremio account sync, proxies and player histories can retain it. Review your provider's logging policy.

Open a movie or episode and choose an EmberStream result. For direct filename searches use the **EmberStream files** catalog in Search. A file in that catalog is a single playable item, including when its name describes a TV episode. Playback starts or reuses the normal download, including resuming a paused selection. Opening a title or a stream list leaves the queue alone. Check Transfers for buffering, missing sources and current progress. Closing the player releases its priorities. The download stays in Ember until you stop or cancel it.

A seek can wait for an entire eD2K part (9,728,000 bytes), including a tail probe for the MP4 index. Playback needs a verified hashset or whole-file verification for a single part. If a link or collection supplied a trusted AICH hash, playback waits until Ember verifies the entire download.

Missing data can cause a retryable 503 or an interrupted stream. Retry Play if your client does not retry. Direct play requires compatible codecs and containers. Browser support differs from native player support. No transcoding or subtitle conversion is provided.

## Settings and upgrades

**Upgrading from the previous addon ID?** After updating emberd, remove the old EmberStream entry in Stremio and reinstall it using the same private manifest URL. The new ID is `io.github.nicpaesk.emberstream`. You can keep your existing key.

Edit `~/.config/emberstream/emberd.toml` and restart. Set absolute paths in `[folders]` for download and shared folders. The default download base is the user's Downloads/Ember. Keep media outside the private data directory. The supplied `emberstream.toml` shows the defaults. To use an existing emberd installation, copy just the [emberstream] section into its config, set enabled to true, supply the public URL and keep web.listen on loopback. The server supports `emberd manifest` and, while stopped, `emberd rotate` with the same --config option as emberd.

| Setting | Default | Range or effect |
|---|---|---|
| search_seconds | 8 | 1–30 seconds to collect partial network results |
| wait_seconds | 25 | 1–120 seconds for the next verified span |
| read_ahead_mib | 24 | 1–128 MiB, scheduled in whole parts |
| sessions | 8 | 1–32 simultaneous playback requests |
| metadata_url | https://v3-cinemeta.strem.io | Cinemeta-compatible HTTPS base or HTTP on loopback |

The provider receives IMDb IDs. Ember sends title keywords to the enabled networks. Search results are cached for 45 seconds and titles for six hours. File entries and playback credentials are memory-only, expire after 24 hours and may be evicted if the caches fill. Reopen the title after a restart. To revoke access, stop, rotate, restart and reinstall the new URL in Stremio.

```bash
cd "$HOME/emberstream"
./stop.sh
./emberstream rotate
./start.sh
```

The launcher stores the database, keys, PID and private log under `~/.local/share/emberstream`. Keep this directory private and back it up separately. For an update, upload the new pair of files, then run the following. The previous application directory is retained for rollback.

```bash
cd "$HOME"
sha256sum -c emberstream-linux-x86_64.tar.gz.sha256 &&
  ./emberstream/stop.sh &&
  mv emberstream "emberstream.previous.$(date +%s)" &&
  tar -xzf emberstream-linux-x86_64.tar.gz &&
  ./emberstream/start.sh &&
  ./emberstream/status.sh
```

## Docker or Podman on Linux

You can also build from this fork with its existing Dockerfile. The following uses the host network to keep both HTTP listeners on the host's loopback interface. Use this mode only on a trusted host. Replace `docker` with `podman` for Podman. The named volumes retain state and downloads. Omit a host-specific [folders] section from the mounted config or use paths within the container. Ensure uid 1000 in the container can read the config and write the volumes.

```bash
docker build -f packaging/emberd/Dockerfile -t emberstream .
cp packaging/emberd/emberstream.toml "$HOME/emberstream-container.toml"
# Edit this copy, set enabled = true and public_url to your HTTPS base.
docker run -d --name emberstream --network host --stop-timeout 90 \
  -e EMBERD_LISTEN=127.0.0.1:4711 \
  -v emberstream-data:/data -v emberstream-downloads:/downloads \
  -v "$HOME/emberstream-container.toml:/etc/emberd/emberd.toml:ro" emberstream
docker exec emberstream cat /data/emberd-setup-code
docker exec emberstream /opt/emberd/emberd manifest
docker stop emberstream
docker start emberstream
```

A container in an isolated network can instead share its network namespace with a trusted HTTPS proxy. Publishing a bridge port by itself cannot reach an in-container loopback listener.

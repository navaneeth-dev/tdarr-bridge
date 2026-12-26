# tdarr-bridge

A lightweight Go rewrite of [tdarr_inform](https://github.com/deathbybandaid/tdarr_inform). One binary, no Docker required.

- **Use case:** When Sonarr or Radarr imports, upgrades, renames, or deletes a file, the bridge tells Tdarr which paths changed.
- **Goal:** Scan only those paths instead of waiting for a full library scan.
- **Old paths:** The bridge removes only the old Tdarr database entry, then rescans that path in case a file has returned. It never deletes media.
- **If Tdarr is offline:** The bridge saves pending scans and retries automatically.

## Run it

In an empty directory, save a strong password in `webhook-password` (one line). Set the Tdarr URL and paths as seen by Sonarr/Radarr (`source`) and Tdarr (`target`).

```sh
chmod 600 webhook-password
mkdir -p state
export TDARR_URL=http://tdarr:8266
export MAPPINGS_JSON='[{"source":"/incoming/movies","target":"/media/movies","library":"movies"}]'
```

Choose **one**:

### Nix (flakes enabled)

```sh
CGO_ENABLED=0 WEBHOOK_PASSWORD_FILE="$PWD/webhook-password" STATE_DIR="$PWD/state" \
  nix shell nixpkgs#go_1_26 -c go run github.com/navaneeth-dev/tdarr-bridge@latest
```

### Docker (Linux)

Download the [amd64 or arm64 binary](https://github.com/navaneeth-dev/tdarr-bridge/releases/latest) for your host, verify it against `SHA256SUMS`, and save it as `tdarr-bridge`.

```sh
chmod +x tdarr-bridge
docker run --rm --user "$(id -u):$(id -g)" -p 5004:5004 \
  -e TDARR_URL -e MAPPINGS_JSON -e WEBHOOK_PASSWORD_FILE=/password -e STATE_DIR=/state \
  -v "$PWD/tdarr-bridge:/bridge:ro" -v "$PWD/webhook-password:/password:ro" \
  -v "$PWD/state:/state" alpine:3 /bridge
```

## Connect Sonarr or Radarr

Add a **Connect → Webhook** using `POST http://bridge:5004/api/events`. Replace `bridge` with the bridge host, use username `tdarr` and your saved password, then click **Test**. Keep port `5004` on a trusted network.

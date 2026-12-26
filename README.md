# tdarr-bridge

A lightweight Go rewrite of [tdarr_inform](https://github.com/deathbybandaid/tdarr_inform). One binary, no Docker required.

- **Use case:** When Sonarr or Radarr imports, upgrades, renames, or deletes a file, the bridge tells Tdarr which paths changed.
- **Goal:** Scan only those paths instead of waiting for a full library scan.
- **If Tdarr is offline:** The bridge saves pending scans and retries automatically.

# 2. Official AX Release Images (Pre-Configured)

The extension comes pre-configured with the official multi-arch (`linux/amd64` & `linux/arm64`), `@sha256` digest-pinned **AX `v0.4.0-rc.2`** images on GitHub Container Registry (`ghcr.io/google/ax`)—**no local Go toolchain, `Dockerfile`, or `localhost` container registry is needed**:

- **`ax-server`**: `ghcr.io/google/ax/ax-server@sha256:0f2e31a9c6e143df613dd7cb03460b8ea48169305268022f92a96503894aefbd`
- **`ax-runner`**: `ghcr.io/google/ax/ax-runner@sha256:0937ebe5ad2d8db6bb25e88ded44d2d65de1b1bd8f0a9a97c6bb3787407d9947` (`python:3.12-slim` + `git` + `curl` + `ax-runner`)
- **`ax-runner-volume`**: `ghcr.io/google/ax/ax-runner-volume@sha256:a85dc4ac3e4b060d9157e3f80c01463544e79a0e92106bacad1e4f3f3cf5e4d5`

Click **Switch Release or Custom Images** only if you want to pin another `google/ax` GitHub release tag or point to a private container registry mirror.

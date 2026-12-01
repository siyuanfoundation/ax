# AX `ax.io/v1alpha1` Manifest Reference

All resources share `apiVersion: ax.io/v1alpha1` and RFC 1123 lowercase `metadata.name` / `metadata.atespace` (default `"default"`). Put `Gateway` and `Workspace` documents **before** `Task` documents in multi-document YAML files.

Official `v0.4.0-rc.2` `ax-runner` image (includes `python3`, `git`, `curl`, `bash`, digest-pinned):
```
ghcr.io/google/ax/ax-runner@sha256:0937ebe5ad2d8db6bb25e88ded44d2d65de1b1bd8f0a9a97c6bb3787407d9947
```

## Parallel Multi-Task Fan-Out Example (1 `Gateway` + 1 Warm `Workspace` + N `Task`s)

```yaml
apiVersion: ax.io/v1alpha1
kind: Gateway
metadata:
  name: walkthrough-gw
  atespace: default
spec:
  egress:
    - https:
        hostnames: ["github.com", "api.github.com", "*.githubusercontent.com"]
    - https:
        hostnames: ["generativelanguage.googleapis.com"]
        effects:
          replaceHeaders:
            - header: x-goog-api-key
              credentialUri: "ate-secret://k8s.io/default/ax-system/gemini-api-creds/api-key"
---
apiVersion: ax.io/v1alpha1
kind: Workspace
metadata:
  name: repo-warm-ws
  atespace: default
spec:
  # Required: ax-server has no default image. Pin by @sha256 digest here so all
  # fan-out Tasks that omit spec.profile inherit this profile and boot warm (~1s).
  profile:
    image: "ghcr.io/google/ax/ax-runner@sha256:0937ebe5ad2d8db6bb25e88ded44d2d65de1b1bd8f0a9a97c6bb3787407d9947"
    resources:
      limits:
        cpu: "1"
        memory: "1Gi"
  setup:
    gateway:
      name: walkthrough-gw
    git:
      - name: origin
        repo: "https://github.com/etcd-io/etcd.git"
        ref: "main"
        dir: "repo"
        depth: 1
    files:
      - path: "AGENTS.md"
        content: |
          - Focus on architecture, key types/interfaces, concurrency & invariants, and interactions with neighboring packages.
      - path: "analyze_pkg.py"
        content: |
          import glob, json, os, ssl, urllib.request

          pkg_dir = os.environ["TARGET_PKG_DIR"]
          out_file = os.environ.get("AX_OUTPUT_FILE", "/workspace/.ax/output")
          done_file = "/workspace/.ax/done"
          os.makedirs(os.path.dirname(out_file), exist_ok=True)

          root = os.path.join("/workspace/repo", pkg_dir)
          files_text = []
          for p in sorted(glob.glob(os.path.join(root, "**", "*.go"), recursive=True)):
              if p.endswith("_test.go"):
                  continue
              rel = os.path.relpath(p, root)
              with open(p, encoding="utf-8", errors="replace") as f:
                  files_text.append(f"### {rel}\n```go\n{f.read()[:4000]}\n```")
          snippet = "\n\n".join(files_text)[:32000]

          ctx = ssl.create_default_context(cafile=os.environ.get("SSL_CERT_FILE"))
          body = json.dumps({
              "contents": [{"parts": [{"text": f"Write a concise architectural code walkthrough of `{pkg_dir}` based on these Go source files:\n\n{snippet}\n\nCover: Purpose, Key Types/Entrypoints, Control/Data Flow, Concurrency/Invariants, and Dependencies."}]}],
              "generationConfig": {"temperature": 0.2, "maxOutputTokens": 4096, "thinkingConfig": {"thinkingLevel": "LOW"}},
          }).encode()
          req = urllib.request.Request(
              "https://generativelanguage.googleapis.com/v1beta/models/gemini-3-flash-preview:generateContent",
              data=body,
              method="POST",
              headers={"Content-Type": "application/json", "x-goog-api-key": os.environ.get("GEMINI_API_KEY", "placeholder")},
          )
          resp = json.loads(urllib.request.urlopen(req, context=ctx, timeout=90).read().decode())
          parts = resp.get("candidates", [{}])[0].get("content", {}).get("parts", [])
          report = "".join(p.get("text", "") for p in parts if not p.get("thought")).strip()
          with open(out_file, "w", encoding="utf-8") as f:
              f.write(f"## Package `{pkg_dir}`\n\n{report}\n")
          with open(done_file + ".tmp", "w", encoding="utf-8") as f:
              f.write("0\n")
          os.replace(done_file + ".tmp", done_file)
---
# Repeat one Task per package — omit spec.profile so every Task boots warm from repo-warm-ws!
apiVersion: ax.io/v1alpha1
kind: Task
metadata:
  name: etcd-pkg-auth
  atespace: default
spec:
  workspace:
    name: repo-warm-ws
  gateway:
    name: walkthrough-gw
  env:
    - name: GEMINI_API_KEY
      value: "placeholder"
    - name: TARGET_PKG_DIR
      value: "server/auth"
  commands: ["python3", "/workspace/analyze_pkg.py"]
  debug: true
```

## Minimal Interactive Sandbox `Task`

Pins `spec.profile.image` by `@sha256` digest and enables `ax ssh`:

```yaml
apiVersion: ax.io/v1alpha1
kind: Task
metadata:
  name: dev-sandbox
  atespace: default
spec:
  profile:
    image: "ghcr.io/google/ax/ax-runner@sha256:0937ebe5ad2d8db6bb25e88ded44d2d65de1b1bd8f0a9a97c6bb3787407d9947"
    resources:
      limits:
        cpu: "1"
        memory: "1Gi"
  debug: true
  commands: ["sleep", "infinity"]
  env:
    - name: ENVIRONMENT
      value: "dev"
```

## `Model` Example

`google` is the currently supported `provider`:

```yaml
apiVersion: ax.io/v1alpha1
kind: Model
metadata:
  name: default-model
  atespace: default
spec:
  provider: google
  model: gemini-3.8-flash
  secretKey:
    name: gemini-api-secret
    key: GEMINI_API_KEY
```

---
name: ax
description: >-
  ALWAYS load and read this skill BEFORE running any `ax` CLI commands or writing AX manifests.
  Orchestrates isolated gVisor/microVM agent sandboxes, Workspaces, Gateways, and Models using the `ax` CLI (`ax.io/v1alpha1`) and VS Code AX tools.
  Use whenever the user mentions AX, `ax`, `ax-local`, Agent Substrate, or asks to set up a sandbox cluster, author or validate AX YAML manifests, fan out parallel sandboxed tasks (such as per-PR or per-package code reviews/walkthroughs), monitor task completion, debug via `ax ssh`, checkpoint with `suspend`/`resume`, or promote tasks across clusters.
---

# Using AX (`ax` CLI & Agent Sandboxes)

AX (`~/.ax/bin/ax`, automatically added to VS Code's `PATH` by the AX extension) runs isolated gVisor/microVM agent sandboxes on [Agent Substrate](https://github.com/agent-substrate/substrate) using four `ax.io/v1alpha1` primitives: **`Task`**, **`Workspace`**, **`Gateway`**, and **`Model`**.

For full annotated YAML templates (including multi-task parallel fan-out), read [`references/manifests.md`](references/manifests.md).

---

## Critical Rules (Avoid Common Mistakes)

1. **Use `ax` only (stay Kubernetes-agnostic) and check environment status first**:
   - **NEVER run `kubectl`** to inspect pods, workers, namespaces, or secrets — AX is intentionally Kubernetes-agnostic.
   - Run `ax local status -o json` and `ax ctx` (or invoke the `ax_status` VS Code tool) before applying manifests so you know which AX context is active and whether `ax-server` is reachable.
2. **Tasks start `Suspended` after `ax apply` — and completion/output live on the data plane**:
   - `ax apply -f manifest.yaml` creates every `Task` in `STATE: Suspended` without consuming a worker or running `spec.commands`.
   - Run **`ax resume task <name>`** to start execution (`ax resume` blocks until the sandbox and workspace report `Ready=True`, then returns with `STATE: Running` while `spec.commands` executes asynchronously).
   - Valid `TaskState` values match Substrate `ActorState`: `Suspended`, `Resuming`, `Running`, `Suspending`, `Crashed`, `Deleting`, `Reverting`. **There is NO `Completed` state and NO `status.outcome.output` field!**
   - **Data-plane completion & output contract (for one-shot / fan-out tasks)**:
     - Always set **`debug: true`** on the `Task` so the coordinator can check completion and read results over `ax ssh`.
     - Have your task script write its final Markdown/text report to **`/workspace/.ax/output`** (`$AX_OUTPUT_FILE`), and then **atomically** write a completion marker file (e.g. write `/workspace/.ax/done.tmp` and `mv` / `os.replace` to **`/workspace/.ax/done`**).
     - The task stays **`Running`** even after its command finishes. Poll completion with `ax ssh <name> -- sh -c 'test -f /workspace/.ax/done' </dev/null`, then read output with `ax ssh <name> -- cat /workspace/.ax/output </dev/null`.
     - **Release capacity on completion**: once output is collected, run `ax suspend task <name>` (preserves `/workspace` snapshot) or `ax delete task <name>` so Agent Substrate immediately schedules the next queued task. Do **not** hardcode a worker concurrency cap — launch all N tasks concurrently (each doing `resume → wait for done → collect output → suspend`) and let Substrate queue them automatically.
3. **`ax get` and `ax describe` do NOT support `-o json` or `-o yaml`!**:
   - **ONLY `ax local status -o json` accepts `-o json`**.
   - **NEVER run `ax get tasks -o json` or `ax get task <name> -o yaml`** — `ax get` treats `-o` as a positional `<name>` argument and fails with `Error: getting task "-o": ... task "-o" not found`!
   - Exact `ax` CLI output formats:
     - `ax get tasks` *(no `-o` flag)* -> plain-text whitespace table (`NAME  ATESPACE  STATE  ACTOR  AGE`). Parse lines after header `NAME` with `cols = line.split()` (`cols[0]` = task name, `cols[2]` = `STATE`: `Suspended`, `Running`, `Crashed`, etc.).
     - `ax get task <name>` *(no `-o` flag)* -> prints that single task's full live **YAML** directly to stdout.
     - `ax describe task <name>` *(no `-o` flag)* -> prints human-readable fields (`State:`, `Actor UID:`, `Conditions:`).
     - *(In VS Code LM-tool hosts, you can also call `ax_list_resources` with `{"kind": "tasks"}` to get JSON directly.)*
4. **Always set a digest-pinned `spec.profile.image` — `ax-server` has NO default image**:
   - Agent Substrate requires `spec.profile.image` to be `@sha256:...` digest-pinned (tag-only references are rejected).
   - Use the official `v0.4.0-rc.2` `ax-runner` image (includes `python3`, `git`, `curl`, `bash`):
     ```yaml
     image: "ghcr.io/google/ax/ax-runner@sha256:0937ebe5ad2d8db6bb25e88ded44d2d65de1b1bd8f0a9a97c6bb3787407d9947"
     ```
   - Set only `spec.profile.resources.limits` (`cpu` and `memory`); `resources.requests` is rejected.
5. **Warm Snapshot Profile Matching (Crucial for Fast N-Task Fan-Out!)**:
   - `Task.spec.profile` uses whole-profile precedence (never field-merged with `Workspace.spec.profile`).
   - Set `spec.profile` (`image` + `resources.limits`) on the shared **`Workspace`**, and **omit `Task.spec.profile`** on all fan-out `Task`s! Every `Task` then inherits `Workspace.spec.profile` and boots in ~1s directly from the pre-warmed snapshot without re-cloning git!
6. **No external network without a `Gateway` — including `Workspace.spec.setup.gateway`**:
   - Sandboxes have **zero external internet egress** without a `Gateway` — including during `Workspace` pre-warming (`spec.setup.git` clones and `spec.setup.commands`)!
   - Whenever `Workspace.spec.setup` accesses the network (such as `git` cloning from GitHub), you **must** bind **`spec.setup.gateway: { name: <gw> }`** on the `Workspace` AND bind `spec.gateway: { name: <gw> }` on each `Task` (listing `Gateway` before `Workspace` before `Task`).
7. **Zero-Trust Egress Credential Injection & SSL CA Bundle**:
   - Never put real API keys in manifests, and **never run `kubectl get secrets`** or read local secret values — credentials are injected transparently at egress outside the sandbox.
   - Check `ax get gateways` first in case an existing `Gateway` already configures the egress rules you need; otherwise declare `Gateway.spec.egress[].https.effects.replaceHeaders` using the standard credential URI (e.g. `header: x-goog-api-key`, `credentialUri: "ate-secret://k8s.io/default/ax-system/gemini-api-creds/api-key"` for Gemini, or `github-creds/token` for GitHub) and pass `GEMINI_API_KEY: "placeholder"` in `Task.spec.env`.
   - Inside the sandbox, `atenet-egress` intercepts HTTPS using a cluster CA mounted at `$SSL_CERT_FILE` (`/run/ate/egress-trust-bundle/trust-bundle.pem`). In Python `urllib.request`, always pass `context=ssl.create_default_context(cafile=os.environ.get("SSL_CERT_FILE"))`.
   - When calling `gemini-3-flash-preview` (`v1beta/models/gemini-3-flash-preview:generateContent`), pass `"thinkingConfig": {"thinkingLevel": "LOW"}` + `"maxOutputTokens": 4096` and filter out thought parts (`"".join(p.get("text", "") for p in parts if not p.get("thought"))`).
8. **Naming, Immutability & Deletion Order**:
   - `metadata.name` and `metadata.atespace` must be lowercase RFC 1123 labels (`[a-z0-9-]`, max 63 chars).
   - `Workspace` and `Task` specs are **immutable** once created.
   - `ax-server` refuses to delete a `Workspace` or `Gateway` while any `Task` binds it — delete `Task`s first.

---

## Core Workflows

### 1. Parallel Multi-Task Fan-Out (e.g. Reviewing N Pull Requests or Walking Through N Packages in Separate Sandboxes)

When the user gives a high-level goal like *"Do a code walkthrough of `etcd/server` package by package by delegating each package to an AX sandbox"*, plan the entire AX workflow autonomously—**do NOT ask the user how to configure `Gateway`/`Workspace`/`Task` and do NOT run all N items inside a single `Task`**. Act as the local coordinator and fan out **N separate AX `Task`s** sharing **1 `Gateway`** and **1 pre-warmed `Workspace`** (read [`references/manifests.md`](references/manifests.md) first for the complete ready-to-adapt YAML template):

1. **Inspect AX status & discover target items locally**:
   - Run `ax local status -o json`, `ax get gateways`, and `ax get tasks` (no `-o` flag!). Never run `kubectl`.
   - Discover the N target items (e.g. list subdirectories/packages or fetch PRs via GitHub API).
2. **Write & apply 1 `Gateway` + 1 shared `Workspace` + N `Task`s in `./<name>.ax.yaml`** (saving `*.ax.yaml` in the workspace gives live VS Code schema validation):
   - `Gateway` allows `["github.com", "api.github.com", "*.githubusercontent.com"]` and `["generativelanguage.googleapis.com"]` with `replaceHeaders` (`x-goog-api-key` -> `ate-secret://k8s.io/default/ax-system/gemini-api-creds/api-key`, injected at egress outside the sandbox).
   - `Workspace` sets **`spec.profile.image`** (`ghcr.io/google/ax/ax-runner@sha256:0937ebe5ad2d8db6bb25e88ded44d2d65de1b1bd8f0a9a97c6bb3787407d9947`) + `spec.profile.resources.limits` (`cpu: "1"`, `memory: "1Gi"`), `spec.setup.gateway`, `spec.setup.git` (`depth: 1`), and `spec.setup.files` containing `/workspace/AGENTS.md` + your analysis script (which writes `/workspace/.ax/output` and atomically writes `/workspace/.ax/done`).
   - Each of the N `Task`s binds the shared `Workspace` and `Gateway`, **omits `spec.profile`** (so it boots warm from the snapshot), sets **`debug: true`**, passes item-specific `env` + `GEMINI_API_KEY: "placeholder"`, and runs `commands: ["python3", "/workspace/<script>.py"]`.
3. **Start all N tasks concurrently and let Substrate queue them**: run each task's full lifecycle (`resume → poll /workspace/.ax/done → read /workspace/.ax/output → suspend`) in its own concurrent thread/coroutine. Do **not** `wait` for all `ax resume` calls before polling/suspending — suspending each finished task releases its worker so Substrate immediately schedules the next queued `ax resume`:
   ```python
   import concurrent.futures, subprocess, time

   target_tasks = ["pkg-auth", "pkg-etcdserver", ...]  # your N task names

   def run_one_task(name: str) -> tuple[str, str]:
       # Blocks in Substrate's queue if all workers are busy, then returns once Running
       subprocess.run(["ax", "resume", "task", name], check=True)
       deadline = time.time() + 300
       while time.time() < deadline:
           chk = subprocess.run(
               ["ax", "ssh", name, "--", "sh", "-c", "test -f /workspace/.ax/done"],
               stdin=subprocess.DEVNULL,
               capture_output=True,
           )
           if chk.returncode == 0:
               break
           time.sleep(3)
       else:
           raise TimeoutError(f"Task {name} did not produce /workspace/.ax/done")
       out = subprocess.check_output(
           ["ax", "ssh", name, "--", "cat", "/workspace/.ax/output"],
           stdin=subprocess.DEVNULL,
           text=True,
       )
       # Suspend to checkpoint /workspace and release capacity for queued tasks
       subprocess.run(["ax", "suspend", "task", name], check=False)
       return name, out

   outputs = {}
   with concurrent.futures.ThreadPoolExecutor(max_workers=len(target_tasks)) as pool:
       for name, out in pool.map(run_one_task, target_tasks):
           outputs[name] = out
   ```
4. **Synthesize the collected outputs** into a cohesive Markdown walkthrough/report for the user.

### 2. Interactive Sandbox Debugging & Promotion

```bash
# Inspect live tasks & status (plain table / YAML — never pass `-o json` to `ax get`)
ax get tasks
ax get task <name>
ax describe task <name>

# Run commands inside a Running task with spec.debug: true
ax ssh <name> -- sh -c 'ls -la /workspace && git status'

# Checkpoint & release worker
ax suspend task <name>

# Promote a task (+ bound Workspace/Gateway) to a remote cluster
ax promote task <name> --to <target-kube-context> --preflight-only
ax promote task <name> --to <target-kube-context> --suspend-source
```

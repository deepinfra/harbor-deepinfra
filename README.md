# harbor-deepinfra

Runs [Harbor](https://github.com/harbor-framework/harbor) tasks on DeepInfra sandboxes: one
sandbox per task, and no Docker on the machine that runs Harbor.

## Install

Harbor 0.27 or newer, Python 3.12 or newer. Install this package into the same environment as
Harbor:

```bash
uv sync            # in this checkout; or: pip install -e .
```

## Run

```bash
export DEEPINFRA_API_KEY=...
uv run harbor run \
  --env harbor_deepinfra:DeepInfraEnvironment \
  --dataset terminal-bench@2.0 --include-task-name <task> \
  --agent oracle --n-concurrent 4
```

The key is read only from `DEEPINFRA_API_KEY`. It is not an option, because Harbor saves
options in each job's `config.json`.

Options go in `--ek key=value`:

| Option | Default | Meaning |
| --- | --- | --- |
| `plan` | smallest that fits | Sandbox plan. Without it the provider takes the cheapest plan with at least the task's `cpus` and `memory_mb`. |
| `api_base` | `https://api.deepinfra.com` | Root URL of the API. |

## What a task needs

- A prebuilt public image in `[environment].docker_image` that the sandbox API accepts. A task
  with only a Dockerfile, or with Docker Compose, is refused before any sandbox is created.
- `tar` and `split` in the image.
- Public network. `no-network` and allowlist tasks are refused.

## Good to know

- Every command runs as root. A task's `user` is ignored, with a warning.
- The sandbox is deleted when the trial ends, also with `--no-delete`.

## Leftover sandboxes

Every sandbox carries the tag `created_by=harbor`. After a run that was killed:

```bash
uv run python -m harbor_deepinfra.sweep            # list, exit code 1 if any are left
uv run python -m harbor_deepinfra.sweep --delete
```

## Tests

```bash
uv run pytest
```

The tests use a fake API that runs commands on the local machine. They make no network calls.

## Licence

Apache-2.0, see [LICENSE](LICENSE).

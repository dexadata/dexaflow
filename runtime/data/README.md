# runtime/data

The package list of the **data variant** of the task image,
`ghcr.io/dexadata/dexaflow-runtime:py3.11-data-<tag>`: the base image
(`runtime/Dockerfile`, stage `runtime-base`) plus Airflow providers (Google's
included) and dbt, for a platform that runs DAGs on the runtime
image as is, with no image build (source mode, ADR 0067).

- `requirements.in`: the top-level packages. Edit this file.
- `overrides.txt`: dependency bounds the lock overrides on purpose, each with
  its reason and when to drop it.
- `requirements.txt`: the lock the image installs with
  `pip --no-deps --require-hashes`. Generated; never edit it by hand.

## Recompile the lock

```sh
uv pip compile --python-version 3.11.5 --python-platform x86_64-manylinux_2_28 \
  --generate-hashes --no-header --emit-index-url \
  --override runtime/data/overrides.txt \
  runtime/data/requirements.in -o runtime/data/requirements.txt
```

`3.11.5` is the floor, not the image's interpreter (the image runs the latest
`python:3.11-slim`). A bare `3.11` means 3.11.0 to the resolver, which skips
releases that need `>=3.11.5` (soupsieve 3.0.4 and later) and pins older,
vulnerable versions.

The image is built for amd64 and arm64 from this one lock. After a recompile,
check that arm64 resolves to the same versions:

```sh
uv pip compile --python-version 3.11.5 --python-platform aarch64-manylinux_2_28 \
  --no-header --override runtime/data/overrides.txt \
  runtime/data/requirements.in -c runtime/data/requirements.txt
```

Its output should list exactly the versions of `requirements.txt`.

## Rules

- **Python 3.11 only.** The lock is resolved for 3.11, and the build fails on
  any other `PYTHON_VERSION`.
- **The base's pins come first.** `requirements.in` repeats the Task SDK,
  certifi and tenacity pins of `runtime/Dockerfile`; bump them in both.
- **setuptools is the one exception.** The base stays on 80.x so older DAG code
  can still import `pkg_resources`. The data variant is new, takes a current
  setuptools (no `pkg_resources`), and so carries none of 80.x's advisories.
  Before adding a package, check it does not import `pkg_resources` without a
  fallback (`grep -rn "import pkg_resources"` over an installed venv).
- **Mind the size.** `apache-airflow-providers-google` alone pulls ray,
  litellm, scipy and pyarrow, and roughly doubles the image (about 1.6 GB
  installed). Check `du` and the advisories (`pip-audit -r requirements.txt`)
  before adding another provider.
- **Fixable findings in the lock block the image.** Its Python packages are
  ours to choose, so a fixable HIGH or CRITICAL finding in one of them, or in a
  jar a wheel bundles, is ours to fix before the image ships (#2247). The
  release scans `py3.11-data-<tag>` before tagging and signing it and stops on
  such a finding, and pull requests that change this directory,
  `runtime/Dockerfile` or `.trivyignore.yaml` run the same scan
  (`.github/workflows/runtime-data-scan.yaml`). Fix a finding by recompiling
  with a patched version (an `overrides.txt` line if a dependency caps it). When
  no release fixes it yet, accept it in `.trivyignore.yaml` with a statement
  and an expiry, scoped by purl to the exact copy, as for ray's bundled jars.
  OS packages of the base are reported by `image-scan.yaml`, not gated here.
  To check before pushing, build the image and run
  `trivy image --pkg-types library --severity HIGH,CRITICAL --ignore-unfixed --ignorefile .trivyignore.yaml <image>`.
- **Every promised import is checked at build time.** The `runtime-data` stage
  of `runtime/Dockerfile` imports each provider, driver and dbt adapter, and
  runs `dbt --version`. When you add a package here, add its import there.
- **Overrides are debts.** The image skips pip's resolver (`--no-deps`), so a
  line in `overrides.txt` is the only way a bound gets broken, and `pip check`
  in the image reports exactly those lines. Remove one as soon as the upstream
  package lifts its bound, and recompile.

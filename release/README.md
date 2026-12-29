# Release scripts

A stigmerge release runs in two stages. Stage 1 cuts the crate release on the operator's Linux box: it bumps the version, commits, tags, publishes to crates.io, and pushes the commit and tags. Stage 2 builds the artifacts and publishes them in GitHub Actions, triggered by the stage-1 tag push. The release box no longer builds artifacts; the artifact build runs in Actions on a tag push.

## Versioning and tags

Versioning is manual. The operator passes the version to `release/release.sh`; nothing is inferred from commit history. The version is shared across the workspace, so every published crate moves to the same version. `stigmerge-e2e` is excluded because its `Cargo.toml` sets `publish = false`. The tag convention is `{crate}-v{version}`, one annotated tag per published crate: `stigmerge-v<version>`, `stigmerge_peer-v<version>`, and `stigmerge_fileindex-v<version>`.

## Stage 1: the crate release

Stage 1 runs on the release box and needs three tools, `cargo`, `git`, and `git-cliff`, plus one secret, `CARGO_REGISTRY_TOKEN`. Check out `main`, make sure the working tree is clean, and run the driver:

```
./release/release.sh 1.2.3
```

The driver runs the phases in a fixed order: preflight, plan, review, publish, and stops on the first failure. The push is the last part of publish.

`preflight.sh` checks that the working tree has no uncommitted changes, HEAD is on `main`, the three tools are installed, and no `{crate}-v{version}` tag exists for the version. The checks cover tools, not secrets; a missing secret fails later at the adapter with a clear message.

`plan.sh` runs in two steps. `--render` sets the version in each published crate manifest and the workspace, refreshes `Cargo.lock`, commits the bump, creates the annotated `{crate}-v{version}` tags, and renders `CHANGELOG.md` with git-cliff, then stops. `--commit` folds the changelog into the bump commit and re-points the tags. Run without a mode, `plan.sh` prints the plan and changes nothing.

The review phase runs `plan.sh --commit` once you confirm the changelog. The driver waits for Enter; Ctrl-C aborts before the changelog is folded in. Edit the rendered section between the two steps to curate it.

The publish phase calls `adapters/crates-io.sh`, which runs `cargo publish` for `stigmerge`, `stigmerge_peer`, and `stigmerge_fileindex`. Cargo reads `CARGO_REGISTRY_TOKEN` from the environment, so export it before you publish. A version already on crates.io counts as success, which makes a re-run safe.

The driver pushes only after publish succeeds: the bump commit to `main` (`git push origin HEAD:main`), then the three tags. A failed publish leaves nothing public. The push uses your git credentials; no `gh` auth is involved. Pushing the `stigmerge-v<version>` tag triggers stage 2.

## Stage 2: the artifact release

Pushing the `stigmerge-v<version>` tag triggers `.github/workflows/release.yml`. The library tags, `stigmerge_peer-v*` and `stigmerge_fileindex-v*`, don't trigger the workflow; the artifacts ship for the `stigmerge` binary crate.

A matrix job with `fail-fast: false` builds each target natively:

| Target | Runner |
| --- | --- |
| `x86_64-unknown-linux-gnu` | `ubuntu-latest` |
| `aarch64-apple-darwin` | `macos-latest` |
| `x86_64-pc-windows-msvc` | `windows-latest` |

Each leg runs `dist build --artifacts=local --target=<triple>` and captures the JSON build manifest as `target/distrib/<triple>-dist-manifest.json`, then uploads `target/distrib` as a named artifact. The global build embeds each archive's sha256 in the homebrew formula from the captured manifests.

The publish job downloads every leg's artifacts into `target/distrib` and runs `release/artifacts.sh <version>`, with the version taken from the tag. The script runs `dist plan`, then `dist build --artifacts=global`, which builds the installers and formula configured in `dist-workspace.toml`: the shell installer, the PowerShell installer, the homebrew formula, and the MSI. Then it calls `adapters/github.sh` and `adapters/docker.sh`.

`adapters/github.sh` creates the GitHub release on the `stigmerge-v<version>` tag, uploads everything in `target/distrib`, and pushes the formula to the `cmars/homebrew-tap` tap. The release body is the changelog entry for the version, read from `CHANGELOG.md`; the action does not install git-cliff, so the adapter reads the entry stage 1 already rendered. `adapters/docker.sh` signs in to Docker Hub, builds the image `stigmerge/stigmerge:<version>` from the repository Dockerfile, and pushes it.

Stage 2 needs these secrets:

- `GITHUB_TOKEN`, the workflow's built-in token, with `contents: write`. The `gh` CLI uses the built-in token for the release create and the asset upload.
- `HOMEBREW_TAP_TOKEN`, a repository secret holding a fine-grained PAT scoped to `cmars/homebrew-tap` with contents write. The tap push is cross-repo, and `GITHUB_TOKEN` gets a 403 there, so the adapter uses this token for the tap clone and push.
- `DOCKERHUB_USERNAME` and `DOCKERHUB_TOKEN`, the Docker Hub credentials the docker adapter signs in with.

## Dry runs and single phases

```
./release/release.sh --dry-run 1.2.3
./release/release.sh --only publish 1.2.3
```

`--dry-run` prints the commands the driver would run and executes nothing; it skips preflight. `--only <phase>` runs a single phase and skips preflight; it accepts `plan`, `review`, or `publish`, and the driver rejects `--only preflight`. Use `--only` to retry one phase after a failure. `artifacts.sh` and the adapters also accept `--dry-run`. `plan.sh` prints the plan unless you pass `--render` or `--commit`; the driver passes `--render` for the plan phase and `--commit` for the review phase.

## Recovery paths

- Aborted review: the bump commit and tags stay local, and `CHANGELOG.md` is modified but uncommitted. Run `git reset --hard HEAD~1`, delete the three `{crate}-v<version>` tags with `git tag -d`, and restore the changelog with `git checkout CHANGELOG.md`.
- Failed publish: the bump commit and tags stay local, and nothing is pushed. Fix the problem and re-run the driver, or revert. Preflight rejects an already-tagged version, so a re-run needs a corrected version.
- Failed push: crates.io is published but the tags are local. Re-push; `git push` of an existing commit and tag is safe to retry.
- Failed stage-2 action: re-run the workflow from the Actions tab, or re-push the tag. The adapters are idempotent: an existing release is skipped, uploads use `--clobber`, the tap commits only when the formula changed, and a docker push of the same version is harmless.

## Adding an adapter for a new forge

An adapter is a script under `release/adapters/` that publishes to one forge. The driver's publish phase calls `adapters/crates-io.sh`; `artifacts.sh` calls `adapters/github.sh` and `adapters/docker.sh`. A new stage-2 forge adapter is called from `artifacts.sh`.

The adapter contract:

- The first argument is the version. The adapter accepts `--dry-run`, which prints what it would do and runs nothing.
- It is idempotent: a re-run after a partial failure finishes without duplicating work or failing on work already done.
- When its secret is missing, it fails with a clear message before doing any work.
- It exits non-zero on failure.

`adapters/github.sh` is the reference implementation. It shows the version handling, the dry-run mode, and the idempotent patterns: the adapter skips an existing release and commits the tap formula only when it changed.

## Workflows

The repository runs four workflows:

- `release.yml`, which builds and publishes the stage-2 artifacts on a `stigmerge-v*` tag push.
- `edge.yml`, which publishes the edge Docker image on every push to `main`.
- `flake.yml`, which builds the Nix flake and runs the flake checks.
- `test.yml`, which runs the workspace build and test suite on pull requests.

`build-farm.yml` is gone; the stage-2 matrix in `release.yml` builds every target natively.
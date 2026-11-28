# Releasing flatpack

Pushing a tag that starts with `v` runs the [Release workflow](../.github/workflows/release.yml). It creates a
draft release, taking its text from `docs/releases/<tag>.md`, and attaches an archive and a SHA-256 checksum
for each of these targets:

- `x86_64-unknown-linux-gnu`
- `aarch64-unknown-linux-gnu`
- `aarch64-apple-darwin`

Nothing is public until you publish the draft.

You need push access to the repository and an authenticated [GitHub CLI](https://cli.github.com/). Replace
`X.Y.Z` with the version throughout.

## Prepare

1. Start from an up-to-date `master` with a clean working tree:
   ```sh
   git switch master
   git pull --ff-only
   git status
   ```
2. Set `version` in `Cargo.toml` to `X.Y.Z`, then update the lock file, as the release is built with `--locked`:
   ```sh
   cargo update --workspace
   ```
3. Write `docs/releases/vX.Y.Z.md`, using the previous release's notes as a model. Cover features and changes,
   downloads and known limitations. Omit a top-level heading: GitHub already titles the release with the tag.

## Verify

1. Run the checks that CI runs:
   ```sh
   cargo fmt --check
   cargo clippy --all-targets -- -D warnings
   cargo coverage
   ```
2. With Docker running, run the Kafka tests that CI skips:
   ```sh
   cargo test --test kafka_integration --test kafka_sasl_integration -- --ignored
   ```

## Tag

1. Commit and push:
   ```sh
   git add Cargo.toml Cargo.lock docs/releases/vX.Y.Z.md
   git commit -m "Prepare the vX.Y.Z release"
   git push origin master
   ```
2. Wait for CI to pass:
   ```sh
   gh run watch
   ```
3. Tag that commit and push the tag:
   ```sh
   git tag -a vX.Y.Z -m "vX.Y.Z"
   git push origin vX.Y.Z
   ```
4. Wait for the Release workflow to finish:
   ```sh
   gh run watch
   ```

## Check the draft

1. Open the draft under [Releases](https://github.com/martin-cowie/flatpack/releases), while signed in. Check
   the text, three archives and three checksum files.
2. Download an archive and its checksum into an empty directory, then verify and extract it. For macOS:
   ```sh
   gh release download vX.Y.Z --repo martin-cowie/flatpack --pattern 'flatpack-aarch64-apple-darwin.*'
   shasum -a 256 -c flatpack-aarch64-apple-darwin.sha256
   tar -xzf flatpack-aarch64-apple-darwin.tar.gz
   ```
3. Copy `config.toml.example` to `config.toml`, point it at a Kafka broker, and run `./flatpack`.
4. Log in with an FTP client, upload a file, and publish it with `SITE SEND`.
5. Repeat steps 2 to 4 for at least one Linux archive, using `sha256sum -c` to verify it.

## Publish

1. Publish the draft:
   ```sh
   gh release edit vX.Y.Z --draft=false --latest
   ```
2. Check that the release appears on the [repository's front page](https://github.com/martin-cowie/flatpack).

## Publish to crates.io

Do this only once the GitHub release has passed its checks and is published. A version on crates.io can be
yanked, but never replaced or deleted. The first time, run `cargo login` with a
[crates.io API token](https://crates.io/settings/tokens).

1. Check out the tagged commit, with a clean working tree:
   ```sh
   git switch --detach vX.Y.Z
   git status
   ```
2. Rehearse the publication, and review the list of files that will ship:
   ```sh
   cargo package --list
   cargo publish --dry-run --locked
   ```
3. Publish:
   ```sh
   cargo publish --locked
   ```
4. Check that the new version installs, then return to `master`:
   ```sh
   cargo install flatpack --version X.Y.Z --locked --root "$(mktemp -d)"
   git switch master
   ```

## Recover from a failure

Before publishing:

1. If a build failed for a passing reason, such as a network error, run the failed jobs again, using the run's
   ID from `gh run list --workflow release.yml`:
   ```sh
   gh run rerun <run-id> --failed
   ```
2. Otherwise, delete the draft and the tag. The first command fails harmlessly if no draft was created, in
   which case delete the remote tag with `git push origin --delete vX.Y.Z`.
   ```sh
   gh release delete vX.Y.Z --cleanup-tag --yes
   git tag -d vX.Y.Z
   ```
3. Fix the problem, then start again from [Verify](#verify), committing the fix before you tag.

After publishing:

1. Leave the release in place, and release the fix as a new version. People may already have downloaded the
   old one.
2. If the faulty version is on crates.io and should not be installed, yank it:
   ```sh
   cargo yank flatpack@X.Y.Z
   ```

## Test the workflow

1. Write and commit `docs/releases/v0.0.1-test.md`.
2. Tag that commit `v0.0.1-test` and push the tag.
3. Check the draft, but do not publish it.
4. Delete the draft and tag, as in step 2 of [Recover from a failure](#recover-from-a-failure), then delete
   the test notes.

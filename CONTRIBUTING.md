# Contributing

## Before writing code

Read [ARCHITECTURE.md](ARCHITECTURE.md) for crate boundaries and the
[RoomKit specification](https://github.com/roomkit-live/roomkit-specs) for shared
behavior. The Python implementation is the public API reference. Demonstrate
behavioral changes with deterministic tests and update the specification when
its contract changes.

Use [api/PYTHON_API.md](api/PYTHON_API.md) and `api/mapping.toml` for the
language-specific API forms. Internal plans under `docs/` are local, ignored
files; they are not prerequisites for contributing or running the checks.

## Setup

The toolchain is pinned in `rust-toolchain.toml`; rustup installs it on first
use. Install the commit-message hook once:

```sh
make hooks
```

## Gates

`make all` passes before every commit: formatting, clippy with warnings
denied, tests, the core's tests without its features (`make test-core`: the
core builds and passes without `system-environment`, which reads the clock),
documentation with warnings denied, `cargo deny` (it fails
when cargo-deny is not installed: `cargo install cargo-deny --locked`), the
check that `roomkit-core` depends, on every target, only on the crates its
allow list names (`scripts/check-core-deps.sh`), every example, each of
which checks what it shows (`make examples`), the pin of the Python
implementation's public API snapshot (`make api-check-pin`) and the tests of
the parity report's scripts (`make api-test`), which need Python 3.11 or
later (`tomllib`) and git. Run `make msrv`
when a change adds a dependency or uses a recent standard library API: the
minimum supported Rust version is the workspace's `rust-version`, written
once in `Cargo.toml` (`make msrv-toolchain` installs it). CI checks the
dependency graph against the security advisories every week.

## Public API

The public API is the Python implementation's, in Rust's terms;
[api/PYTHON_API.md](api/PYTHON_API.md) records the language-specific forms. `make api-parity` reports,
from rustdoc's HTML, what differs from Python's snapshot pinned in
`api/python/` (`make api-sync` pins another roomkit commit), and
`api/mapping.toml` holds what its rules do not give. A change to the public
API keeps the report free of findings no entry covers, and of dead entries.

## Code

- English everywhere: code, comments, documentation, examples, test data.
- Public names are plain words, taken from the RFC where it names the concept.
- Library code never panics on input: no `unwrap`, `expect`, `panic!`,
  indexing or string slicing outside tests. Errors are `thiserror` types.
- A lint is silenced with `#[expect(lint, reason = "...")]`, never `allow`.
- Every public item is documented; an item implementing an RFC rule cites it
  (`RFC §7.5 rule 2`).
- One responsibility per function: a function either orchestrates named steps
  or performs one.
- `roomkit-core` performs no I/O: no clock reads, files, sockets, threads or
  locks (`crates/roomkit-core/clippy.toml` refuses them). Time and identifiers
  come from the operation's `Environment`.

## Tests

- One behaviour per test, named after it:
  `muted_source_commits_the_event_blocked`.
- A test that checks an RFC rule names the section in its module or its name.
- Operations are tested by their trace: scripted outcomes in, expected effects
  and result out.

## Conformance results

`make test` runs the shared conformance scenarios (`conformance/`) on the
in-memory store, on one thread and on four workers. The SQLite adapter
lives in `roomkit-providers`. When
`ROOMKIT_CONFORMANCE_JUNIT` names a directory, a relative one read from the
repository's root, each pass also writes `<backend>-<runtime>.xml` there: a
JUnit XML report with one case per scenario, named by its id, under the class
`conformance.<backend>.<runtime>` (runtime `current_thread` or
`multi_thread_4`), passed, failed or skipped, and the commit the run was at,
with whether tracked files differed from it. The scenarios no runner here
runs are skipped with their reason. Without the variable nothing is written.

```sh
ROOMKIT_CONFORMANCE_JUNIT=target/conformance cargo test -p roomkit --test conformance
```

The scenarios with `setup.executors` run on a distributed turn backend, its
nodes on a broker and a registry of this process: the conformance is the
core's, and needs no service beside it. A service that implements the
backend's ports (`TurnBroker`, `TurnRegistry`) is proven where it lives, by
its own tests.

roomkit-specs records these files as execution receipts, from a clean commit
(`conformance/TRACEABILITY.md`, "Execution receipts").

The core's runner runs those scenarios a second time on four workers, the kit
served by the runner's own transport, written on the public contract alone
(roomkit-specs `conformance/README.md`, "On a transport written on the
contract alone"): the test
`every_scenario_with_executors_gives_the_same_on_the_contract_alone`. That
pass writes no file.

## Examples

Clone [roomkit-examples](https://github.com/roomkit-live/roomkit-examples)
beside the SDK before running `make all`. Set `EXAMPLES_DIR` if your checkout
is elsewhere. `make examples` builds the catalogue with the SDK in this
working tree. The runner uses a temporary manifest and leaves both lockfiles
untouched. CI pins the catalogue revision in its workflow.

Keep regression tests here. Add runnable programs to the [Rust catalogue](examples/README.md).
Use the same name as the Python scenario when the two show the same task.
Keep the SDK calls visible and put reusable fixtures in `rust/shared/`.
Return the exit code from `shared::Checks`. Include a run command and the
relevant RFC sections in the header.

## Dependencies

Ask before adding a production dependency. `roomkit-core` may depend only on
the dependency allowlist enforced by `scripts/check-core-deps.sh`.
`deny.toml` lists the licenses and sources the graph may contain.

## Commits

- A subject of at most 72 characters, `type(scope): summary`, the scope
  always given: `feat(core): ...`, `fix(runtime): ...`, `docs(rfc-gaps): ...`,
  `chore(ci): ...`. The body says what changed and why, and names the ticket.
- Reference RoomKit's own tickets (`RMK-...`). The repository is public: never
  name a downstream application or its tickets. The commit-msg hook and CI
  check both rules (`scripts/check-commit-message.sh`; `make hooks` installs
  the hook).
- Add a line to `CHANGELOG.md` under `Unreleased` for every change a user of
  the crates would notice.

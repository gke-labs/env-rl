# Plans

One row for each plan directory. `hack/verify/plans.py` renders this file from the `plan.toml` of
each plan. Do not edit the file. After a change to a `plan.toml`, run
`hack/verify/plans.py --update`. `make verify-plans` fails when the file is stale.

A new plan adds a directory with a `plan.toml`: a `title`, the GitHub login of the `owner`, and the
`prefixes` of its criteria IDs. A prefix belongs to one plan. [AGENTS.md](../../AGENTS.md) has the
rules for criteria.

| Plan                                            | Title                                                                    | Owner              | Prefixes               |
| ----------------------------------------------- | ------------------------------------------------------------------------ | ------------------ | ---------------------- |
| [`ate-env-api`](./ate-env-api/)                 | ate-env-api: derived templates, guest wake, probes, environment metadata | sunnylovestiramisu | `AE`, `WF`, `TS`, `EM` |
| [`caller-auth`](./caller-auth/)                 | TLS, caller authentication and per-caller authorization                  | sunnylovestiramisu | `CA`                   |
| [`e2b-runtime-support`](./e2b-runtime-support/) | E2B runtime support                                                      | tomergee           | `E2B`                  |
| [`egress-policy`](./egress-policy/)             | Per-environment egress policy                                            | sunnylovestiramisu | `EG`                   |
| [`fleet-sdk`](./fleet-sdk/)                     | Client-only fleet gaps                                                   | sunnylovestiramisu | `FL`                   |
| [`go-client-parity`](./go-client-parity/)       | Go client parity with the Python client                                  | tomergee           | none                   |
| [`harbor`](./harbor/)                           | Harbor environment provider                                              | tomergee           | `HB`                   |
| [`manifest-hardening`](./manifest-hardening/)   | Manifest hardening                                                       | sunnylovestiramisu | `MH`                   |
| [`nemo-gym`](./nemo-gym/)                       | NeMo Gym sandbox provider                                                | tomergee           | `NG`                   |
| [`openhands`](./openhands/)                     | OpenHands integration                                                    | tomergee           | `OH`                   |
| [`port-proxy`](./port-proxy/)                   | Port proxy forwarding                                                    | sunnylovestiramisu | `PP`                   |
| [`preflight-warmer`](./preflight-warmer/)       | PreflightWarmer: place task images across nodes before a run             | tomergee           | `PW`                   |
| [`resumable-exec`](./resumable-exec/)           | Resumable exec streams                                                   | sunnylovestiramisu | `RS`                   |
| [`sandbox-fleet-site`](./sandbox-fleet-site/)   | Sandbox fleet site                                                       | tomergee           | `FS`                   |
| [`swebench-loader`](./swebench-loader/)         | swebench-loader benchmark driver                                         | vicentefb          | `SL`                   |
| [`telemetry`](./telemetry/)                     | Telemetry and the OpenTelemetry adapter                                  | tomergee           | `AC`                   |
| [`tunix`](./tunix/)                             | Tunix integration                                                        | Edwinhr716         | `TX`                   |
| [`uni-agent`](./uni-agent/)                     | uni-agent provider                                                       | Edwinhr716         | `UA`                   |

# Python client quickstart

[`quickstart.py`](./quickstart.py) uses the Python client (`ate_env_rl.Client`) end to end against
a running `ate-env-api`: create an environment, run a shell command, write and read a file, follow
a process's output, and delete the environment. The client's guide is
[`clients/python/README.md`](../../clients/python/README.md).

## Run

```sh
pip install -e clients/python
kubectl port-forward -n ate-env svc/ate-env-api 7777:7777
python examples/python-quickstart/quickstart.py
```

The script dials plaintext `localhost:7777` with no bearer token, while `ate-env manifest` deploys
`ate-env-api` with TLS (`--api-tls=podcert`) and a required token by default. Deploy a test
instance with `ate-env manifest --api-tls=off --insecure-no-auth`, or change the script's endpoint
to `https://127.0.0.1:7777` with `SUBSTRATE_ENV_TLS_CA_FILE`, `SUBSTRATE_ENV_TLS_SERVER_NAME`, and
`SUBSTRATE_ENV_AUTH_TOKEN` (or `auth_token=`). Against the default deployment, plaintext calls fail
with `Unavailable` (`error reading server preface: EOF`) and unauthenticated calls fail with
`Unauthenticated`.

The example is provided as is ([docs/support.md](../../docs/support.md)).

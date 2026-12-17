# Installing Kite

Everything runs in your own account, from one image. `chart/facts.yaml` says what runs, which ports and destinations it
uses, what it stores and what nobody has verified yet; the chart is made from it and the tests compare the modules with it.

| You have | Command |
|---|---|
| One machine, to look at it | `python deploy/trial.py` |
| A Kubernetes cluster, to look at it | `python deploy/operate.py upgrade --size trial --values my.yaml` |
| A Kubernetes cluster (AKS, EKS, GKE, OpenShift) | `python deploy/operate.py upgrade --size small --values my.yaml` |
| An Azure, AWS or Google Cloud account | `python deploy/operate.py install azure --vars my.tfvars` |

- `my.yaml` starts from `tests/install.yaml`, the values that have to be given; `chart/values.yaml` explains all of them.
  A trial needs `privacy.region` and `image.registry` only. Sizes are small (one copy), medium and large.
- `my.tfvars` needs the variables without a default in `tofu/<cloud>/variables.tf`. An existing network, database, event
  bus or catalog is named there too. Signing in uses `az` and `kubelogin`, `aws`, or `gcloud` and its GKE plugin.
- The small way without Kubernetes is `platform = "containers"` on Azure (Container Apps) and AWS (Fargate).
- Kite needs a Git server of yours for policies and definitions (`repository.*`). The rules that it ships are in force from
  the first day; the signed image vouches for them. Your own rules, and changes to the shipped ones, take effect when two
  people of `repository.signers` have signed the commit that makes them: one merges the proposal (`git merge -S --no-ff`),
  another signs that very merge (`git tag -s`). Until then the rules from before go on. Protect `refs/kite/trusted` from
  everybody but Kite, and undo a change with a new signed commit, never by moving the branch back.
- Say where metrics go (`telemetry.endpoint`), or `telemetry.exporter: none`. `chart/files/alerts.yaml` has the alert rules
  for any Prometheus; `monitoring.prometheusRule: true` installs them.

## What it costs

`python deploy/operate.py cost` adds it up from `costs.toml`: US dollars a month at list prices of 2026-12-17, US regions,
idle, with the fewest pods of each size.

| | small | medium | large | what drives it |
|---|---|---|---|---|
| Azure | 251 | 2,376 | 8,559 | machines; then Event Hubs (750 of medium, 3,000 of large) |
| AWS | 358 | 2,215 | 7,619 | machines; then Aurora or Kafka; private endpoints and NAT gateways 300 |
| Google | 187 | 1,198 | 5,461 | pods; then Cloud SQL |

Not in it: objects (about 23 dollars a TB and month, kept twice), listings for backups (up to about 120 a month on S3),
traffic, logs, models, support, and the Iceberg catalog that Azure medium and large need from you.

What a size carries is measured on one machine only (`measured` in `chart/facts.yaml`). Medium matches about 5 million
records about people in one load and large about 21; for more, `loader.people` stands up a worker of the size it needs.

## Running it

Every command takes the values of the running installation unless you give others; `operate.py --help` has the details.

| | |
|---|---|
| `upgrade` | tables first, then the pods; then `check` proves keys, policy, audit log and network rules |
| `upgrade --downtime` | for a version whose tables stop the one before; asks for a recent backup, and nothing goes back by itself |
| `backup`, `restore` | which moments there are; the objects and tables of one moment |
| `rotate` | after a new master key |
| `move --size medium` | from small to medium: empties the local event bus, then makes the tables in the new catalog |

## Who connects to what

`python deploy/operate.py network --values my.yaml` prints every connection of this installation for those who open
firewalls, as a table, `--as csv` or `--as json`: from, to, port, protocol, reason, data. The network policies are made of
the same list, and the ports follow from the addresses in your values.

Systems that people connect on a screen are on public addresses only until you name your networks in `sources.inside`, and
their products in `sources.connectors`; `sources.public: false` keeps Kite inside altogether. Kite then refuses what the
network would not let through before anybody waits for it, and writes the request to you (capability `fabric.reach`; with
its answer in a file, `--connected` adds those systems to the list). What serves the node, the cluster's own services and
Kite's own database stay closed whatever you open.

`python deploy/ci/silent.py` runs the image with a recorder on the wire and fails on any connection that is not in the
list.

## Drivers that only you may install

SAP HANA, Teradata, Db2, Synapse, SQL Server, Fabric, Redshift and Oracle need a driver of the vendor that nobody may pass
on. `python deploy/build.py extend --drivers <folder>` puts yours on top of the released image, with unixODBC from your own
mirror; `build.py --help` shows the folder. Until then the connect screen says what is missing. SQL Server and Redshift can
be read through Trino without any of this.

## Screens

The image holds the web application and serves it at the address of the API. People sign in with a public client of your
identity provider: name it in `signIn.web.clientId`, with the redirect `<url>/auth/callback`.

## Your own registry, or no internet

`python deploy/mirror.py settings` lists one setting for each kind of package (PyPI, crates, npm, operating system,
DuckDB extensions, drivers, programs, images, models) with the type of Artifactory repository to create.
`mirror.py collect --to <directory>` gathers it all with checksums; with `KITE_BUNDLE=<directory>` building, scanning and
the modules use nothing else. `docs/evidence/runs/offline.txt` is such a run. The finished image downloads nothing.

## Building the image

`python deploy/build.py image`, then `verify`, `scan` and `push`. It needs uv, Go and rustup, and no container engine;
`verify` uses one when there is one. An image says which sources its compiled parts come from (labels
`dev.kite.sources.*`); others than those beside them are refused when it is built and before anything is installed.
`KITE_REGISTRY` names the registry, `--key` your signing key.

## Tests

`python deploy/ci.py` runs the full gate with real servers beside it, on a laptop as in a pipeline.
`python deploy/ci/cluster.py` installs Kite in a cluster made for tests and calls it healthy only when a person who signed
in has read a fact, and nobody has without saying what for; `--here` starts that cluster on a Linux machine.
`.github/workflows/gate.yml` only calls these; any other pipeline can do the same.

# Wikipedia Pageviews Analytics

Spark pipeline for analysing Wikipedia article traffic from Wikimedia dumps.
It downloads source data, builds Parquet tables, and produces Vega-Lite chart
specifications for these questions:

1. Traffic by category and hour of day.
2. Traffic spikes and mentions in "In the news".
3. Traffic decay after a peak.
4. Relationship of article length and revision count to traffic.
5. Traffic by day of week.

The project has two profiles: `config.yaml` for Simple English Wikipedia and
`config.enwiki.yaml` for English Wikipedia. The English profile needs more
disk, memory, and time; it is required for Q2 because Simple English has no
maintained "In the news" page.

## Use

The published image is `ghcr.io/coding-seal/big-data`. It contains the
application and dependencies, but not Wikimedia data. Docker is sufficient;
replace `docker` with `podman` if preferred.

Run the default Simple English profile:

```sh
docker run --rm \
  -v "$(pwd)/data:/app/data" \
  ghcr.io/coding-seal/big-data:latest
```

Run the English Wikipedia profile:

```sh
docker run --rm \
  -e BIG_DATA_CONFIG=config.enwiki.yaml \
  -e SPARK_DRIVER_MEMORY=6g \
  -v "$(pwd)/data:/app/data" \
  ghcr.io/coding-seal/big-data:latest
```

Both commands run `download`, `build-silver`, and `build-gold`. Downloads and
generated data persist in `./data/`; chart specifications are written to
`data/gold/<wiki>/`.

The image is published automatically on pushes to `master` as `latest`. A tag
such as `v1.2.3` additionally publishes `v1.2.3`, `1.2.3`, `1.2`, and `1`.
The GitHub Container Registry package must be public for anonymous pulls.

## Development

### Container workflow

Requires Docker or Podman and [just](https://just.systems/).

Build and run the distributable image from the checkout:

```sh
just docker::build
just docker::run
```

Start a development shell with the checkout bind-mounted:

```sh
just docker::dev
```

Inside that shell, use the pipeline recipes:

```sh
just pipeline::download
just pipeline::build-silver
just pipeline::gold
just pipeline::question q1_topic_time
just pipeline::site
```

Set `BIG_DATA_CONFIG=config.enwiki.yaml` before a command to use English
Wikipedia. Set `SPARK_DRIVER_MEMORY=6g` for that profile.

### Local workflow

Without containers, install `uv` and JDK 17. Python 3.11 is pinned by
`pyproject.toml` and provisioned by `uv`.

```sh
uv sync
uv run python3 src/run.py download
uv run python3 src/run.py build-silver
uv run python3 src/run.py build-gold
uv run python3 src/run.py build-site
```

Use the English profile by adding `--config config.enwiki.yaml` before the
command, for example:

```sh
SPARK_DRIVER_MEMORY=6g uv run python3 src/run.py \
  --config config.enwiki.yaml build-gold
```

`build-site` turns existing `data/gold/<wiki>/*.json` files into the committed
static site in `results/site/`. GitHub Pages deploys that directory after a
push to `master`.

## Project Structure

- `src/sources/`: download and parse Wikimedia datasets.
- `src/pipeline/`: bronze, silver, gold, Spark, and static-site stages.
- `src/questions/`: one module per research question.
- `config*.yaml`: wiki and time-window profiles.
- `data/`: local bronze, silver, and gold data; ignored by Git.
- `results/site/`: committed static result site.

See [`docs/arch/README.md`](docs/arch/README.md) for the architecture and
[`docs/sources/README.md`](docs/sources/README.md) for source datasets.

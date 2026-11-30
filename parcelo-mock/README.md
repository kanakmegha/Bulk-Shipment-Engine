# Parcelo mock API

This folder contains the Parcelo mock used in the take-home assignment. You build the Docker image yourself from this folder. You don't need a registry or any credentials.

Requirements: Docker with Compose v2. Nothing else needs installing.

## 1. Build the image

From inside this folder:

```bash
docker build -t parcelo-mock:1.0 .
```

The build takes under a minute and works on Intel and Apple Silicon. Wherever the assignment brief says `[registry]/parcelo-mock:1.0`, use `parcelo-mock:1.0`.

## 2. Add it to your project

Copy this folder into your repo as `parcelo-mock/`, then add the service to your `docker-compose.yml`:

```yaml
services:
  parcelo:
    build: ./parcelo-mock
    image: parcelo-mock:1.0
    command: ["serve", "--seed", "42", "--brownout"]
    ports: ["4000:4000"]
```

Inside the Compose network, your backend reaches it at `http://parcelo:4000`. From your machine it is at `http://localhost:4000`. Every `/v1` request needs the header `X-Api-Key: candidate`.

Please don't change the files in `parcelo-mock/`. We run your submission against our own copy.

## 3. Generate the input CSVs

```bash
docker run --rm parcelo-mock:1.0 generate --seed 42 --file load  > load_10k.csv
docker run --rm parcelo-mock:1.0 generate --seed 42 --file small > small_200.csv
docker run --rm parcelo-mock:1.0 generate --seed 42 --rows 500   > dev_500.csv    # any size, for development
```

A running mock also serves the two files at `http://localhost:4000/__datasets/load.csv` and `/__datasets/small.csv`. Always use the same seed as the server.

## 4. Read the contract

```bash
docker run --rm parcelo-mock:1.0 readme                              # result CSV columns, job API contract
docker run --rm parcelo-mock:1.0 openapi > parcelo-openapi.yaml      # Parcelo request/response schemas
```

The `readme` output is part of the assignment. It defines:

- the exact columns of the result CSV
- the three job endpoints the scenario script calls: `POST /jobs`, `GET /jobs/{id}` and `GET /jobs/{id}/result.csv`

## 5. Run the scenario before you submit

From the folder that holds your `docker-compose.yml`:

```bash
docker run --rm parcelo-mock:1.0 scenario-script > run_scenario.sh
bash run_scenario.sh
```

The script resets Parcelo, uploads both files, kills and restarts your `backend` service partway through, and waits for both jobs to finish. It writes results, timings, peak memory and `/__stats` to `scenario-output/`. If your backend service or port differ, set `BACKEND_SERVICE` and `BACKEND_URL` before running it. On Windows, run it from WSL or Git Bash.

## Helper routes (for measuring only; your app must not call them)

| Route | Purpose |
| --- | --- |
| `GET /health` | Liveness |
| `GET /openapi.yaml` | API schema |
| `GET /__stats` | Calls, `429`s, lockouts, max in-flight, wasted calls |
| `POST /__reset` with `{"seed": 42, "brownout": true}` | Reset counters and data without restarting |
| `GET /__datasets/load.csv`, `GET /__datasets/small.csv` | Input files for the current seed |

## About the source

The mock's source is in `src/`, and you're free to read it. Your app must get all its data through the Parcelo API, as it would with a real vendor. We check `/__stats` and run a seed you haven't seen, so results that weren't fetched through the API will show.

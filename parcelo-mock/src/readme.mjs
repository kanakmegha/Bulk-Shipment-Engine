export const README = `PARCELO MOCK 1.0
================

Commands (docker run --rm <image> <command> ...):

  serve [--seed 42] [--brownout] [--port 4000]
        Run the Parcelo API. This is the default command.

  generate --seed 42 --file load      > load_10k.csv   (10,000 rows)
  generate --seed 42 --file small     > small_200.csv  (200 rows)
  generate --seed 42 --rows 500       > dev_500.csv    (any size, for development)
        Write an input CSV to stdout. Use the same seed as the server.

  scenario-script > run_scenario.sh
        Print the scenario script reviewers run.

  openapi > parcelo-openapi.yaml
        Print the API schema (also served at GET /openapi.yaml).

  readme
        Print this text.

Helper routes on the running server (no API key, no rate limits; your app must not call them):
  GET  /health
  GET  /openapi.yaml
  GET  /__datasets/load.csv  and  /__datasets/small.csv
  GET  /__stats
  POST /__reset   {"seed": 42, "brownout": true}

INPUT CSV
  UTF-8 with BOM, CRLF line endings, header: tracking_number,order_id
  Contains duplicates (case, spaces, hyphens), blank lines and malformed numbers on purpose.
  A valid tracking number, once normalised, matches ^PX[0-9]{10}$.

RESULT CSV (what GET /jobs/{id}/result.csv must return)
  One row per non-blank input row, in any order. Header, in this order:

  tracking_number        normalised number (for malformed rows: the raw input, trimmed)
  order_id               from the input, may be empty
  status                 ok | not_found | failed
  error                  reason when status is failed, else empty
  carrier                from the shipment
  shipment_status        label_created | in_transit | out_for_delivery | delivered | exception
  origin_city            shipment.origin.city
  event_count            number of scan events across all pages
  first_scan_at          occurred_at of the first event, exactly as Parcelo returned it
  last_event_at          occurred_at of the last event
  last_event_location    location of the last event
  last_event_description description of the last event
  address_status         valid | corrected | invalid for shipments not delivered; empty if delivered

  Malformed rows: status=failed, error=invalid_tracking_number, enrichment columns empty.
  not_found rows: enrichment columns empty.

JOB API CONTRACT USED BY run_scenario.sh
  POST /jobs                 multipart/form-data, field "file" -> JSON containing "id"
  GET  /jobs/{id}            JSON containing "state"; finished states: done, failed, cancelled
  GET  /jobs/{id}/result.csv the result file above
  Everything else about your API is up to you.
`;

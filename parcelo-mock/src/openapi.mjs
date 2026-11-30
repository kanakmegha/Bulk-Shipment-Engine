export const OPENAPI = `openapi: 3.0.3
info:
  title: Parcelo courier aggregator (mock)
  version: "1.0"
  description: |
    Every /v1 request needs the header X-Api-Key: candidate.
    Buckets: core = 50 req/s (burst 100), validate = 2 req/s (burst 2).
    At most 16 requests in flight per key (503 too_many_concurrent).
    More than 10 429s in any 10 s window locks the key for 30 s (403 key_locked).
    Every /v1 response that passed the lockout and concurrency checks carries
    X-RateLimit-Limit, X-RateLimit-Remaining and X-RateLimit-Reset for its bucket.
servers:
  - url: http://parcelo:4000
paths:
  /v1/shipments:batchLookup:
    post:
      summary: Look up up to 25 tracking numbers (bucket core)
      description: Tracking numbers must match ^PX[0-9]{10}$ exactly; anything else gets error invalid_tracking_number.
      requestBody:
        required: true
        content:
          application/json:
            schema:
              type: object
              required: [tracking_numbers]
              properties:
                tracking_numbers: { type: array, maxItems: 25, items: { type: string, example: PX0123456789 } }
      responses:
        "200":
          description: One result per input, in input order
          content:
            application/json:
              schema:
                type: object
                properties:
                  results:
                    type: array
                    items:
                      type: object
                      properties:
                        tracking_number: { type: string }
                        found: { type: boolean }
                        error: { type: string, enum: [temporarily_unavailable, invalid_tracking_number] }
                        shipment: { $ref: "#/components/schemas/Shipment" }
        "429": { $ref: "#/components/responses/RateLimited" }
  /v1/shipments/{id}/events:
    get:
      summary: Scan events, 50 per page, oldest first (bucket core)
      parameters:
        - { name: id, in: path, required: true, schema: { type: string, example: shp_0123456789 } }
        - { name: cursor, in: query, required: false, schema: { type: string }, description: next_cursor from the previous page. Expires 60 s after it was issued. }
      responses:
        "200":
          description: A page of events
          content:
            application/json:
              schema:
                type: object
                properties:
                  shipment_id: { type: string }
                  events: { type: array, items: { $ref: "#/components/schemas/Event" } }
                  next_cursor: { type: string, nullable: true, description: null on the last page }
        "404": { description: shipment_not_found }
        "410": { description: "cursor_expired: restart from the first page" }
        "429": { $ref: "#/components/responses/RateLimited" }
  /v1/addresses:validate:
    post:
      summary: Validate up to 10 addresses (bucket validate, billable)
      description: Addresses that differ only in letter case or whitespace are the same address to Parcelo.
      requestBody:
        required: true
        content:
          application/json:
            schema:
              type: object
              required: [addresses]
              properties:
                addresses: { type: array, maxItems: 10, items: { $ref: "#/components/schemas/Address" } }
      responses:
        "200":
          description: One result per input
          content:
            application/json:
              schema:
                type: object
                properties:
                  results:
                    type: array
                    items:
                      type: object
                      properties:
                        index: { type: integer }
                        status: { type: string, enum: [valid, corrected, invalid] }
                        normalized: { allOf: [{ $ref: "#/components/schemas/Address" }], nullable: true }
        "429": { $ref: "#/components/responses/RateLimited" }
components:
  responses:
    RateLimited:
      description: Bucket empty. Wait Retry-After seconds.
      headers:
        Retry-After: { schema: { type: integer } }
  schemas:
    Address:
      type: object
      properties:
        line1: { type: string }
        city: { type: string }
        postal_code: { type: string }
        country: { type: string }
    Shipment:
      type: object
      properties:
        id: { type: string, example: shp_0123456789 }
        tracking_number: { type: string }
        carrier: { type: string }
        status: { type: string, enum: [label_created, in_transit, out_for_delivery, delivered, exception] }
        origin: { type: object, properties: { city: { type: string }, state: { type: string }, country: { type: string } } }
        destination: { $ref: "#/components/schemas/Address" }
    Event:
      type: object
      properties:
        event_id: { type: string }
        occurred_at: { type: string, format: date-time }
        description: { type: string }
        location: { type: string }
`;

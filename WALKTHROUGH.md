# Atlas-Enhanced Agentic Fleet Management: Walkthrough

This walkthrough guides you through the full real-time agent pipeline with MongoDB Atlas as the agent's operational state, context and action log, fed by Kafka and Flink on Confluent Cloud.

### What This Demo Showcases

1. **Flink MongoDB Sinks:** Zone traffic aggregates and detected anomalies flow from Flink through Kafka sink topics and ASP into Atlas collections (`analytics.zone_traffic`, `analytics.zone_anomalies`), powering Mission Control and historical analysis.
2. **Atlas Stream Processing (ASP):** Five ASP processors handle event publication to Kafka, dispatch log capture, zone traffic ingestion, anomaly ingestion, and RAG-enrichment merge, all running natively on Atlas.
3. **Voyage AI Embeddings:** Events are embedded using MongoDB's Atlas-hosted Voyage AI endpoint (`ai.mongodb.com`) via both a Python seeding step at deploy time (document embedding) and Flink `ML_PREDICT` (query embedding), producing aligned 1024-dimension vectors.
4. **Enhanced Vector Search:** The knowledge base uses an enriched schema with structured metadata (zone, event type, impact level, attendance) for pre-filtered vector search.

## Prerequisites

**Installation instructions:**

```bash
brew install uv git python && brew tap hashicorp/tap && brew install hashicorp/tap/terraform && brew install --cask confluent-cli docker-desktop
```

**Windows:**
```powershell
winget install astral-sh.uv Git.Git Docker.DockerDesktop Hashicorp.Terraform ConfluentInc.Confluent-CLI Python.Python
```

Once software is installed, you'll need:
- **LLM Access:** AWS Bedrock API keys. For AWS SSO, use AWS access portal → your account → Command line or programmatic access, Option 1. Copy `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, and `AWS_SESSION_TOKEN` into `TF_VAR_aws_bedrock_access_key`, `TF_VAR_aws_bedrock_secret_key`, and `TF_VAR_aws_session_token`.
- **MongoDB Atlas:** M10+ cluster with ASP and Voyage AI enabled on your Atlas project
- **Voyage AI API Key:** Available from your MongoDB Atlas project settings
- **Atlas Admin API Key:** Project API key public/private pair with Project Owner permissions. In Atlas, open your project, then go to Security → Project Identity & Access → Applications → API Keys → Create API Key. Change the default Project Read Only permission to Project Owner, copy the private key immediately, and add your current IP to the key's API Access List.
- **AWS credentials:** For MCP server auto-deployment. Docker and AWS CLI must be installed. `scripts/mcp_deploy.py` uses the AWS CLI, so set the same three AWS export lines in your shell or set `AWS_PROFILE` to an SSO profile.

AWS SSO credentials expire after about 12 hours. Refresh them and rerun `uv run deploy` because the Flink Bedrock connection keeps the values it was deployed with.

> [!WARNING]
>
> **AWS Bedrock Users:** You must enable model access for the configured LLM. The default is Claude Sonnet 4.6 (via the cross-region `global.` inference profile). Visit the [Model Catalog](https://console.aws.amazon.com/bedrock/home#/model-catalog), find your configured model, and request access if needed. To change the model, set `TF_VAR_bedrock_model_id` in `.env` (see [docs/CONFIGURATION.md](docs/CONFIGURATION.md)).

## Deploy

First, clone the repo:

```bash
git clone https://github.com/mongodb-developer/mongodb-kafka-flink-realtime-agentic-ai.git
cd mongodb-kafka-flink-realtime-agentic-ai
cp .env.example .env
confluent login
```

Open `.env` and fill in any credentials you already have. The deploy wizard prompts for missing values and saves them back to `.env`.
Run `confluent login` once on this machine. It opens a browser SSO flow and saves the CLI session used by the deploy preflight.

Run the deployment script:

```bash
uv run deploy
```

The deployment script will prompt you for:
- AWS Bedrock API keys and the session token for temporary SSO credentials
- MongoDB Atlas connection string, username, and password
- **Atlas Admin API keys** (public key, private key, project ID, cluster name)
- Voyage AI API key

The deploy script handles the complete setup in one pass:

1. **MCP Server:** MongoDB MCP Server is auto-deployed to AWS ECS Express Mode with a compatibility proxy
2. **Terraform** deploys 14+ Flink SQL DDL resources (connections, tables, models, views)
3. **Credentials:** Kafka and Schema Registry credentials are saved to `.env` for CLI tools
4. **Atlas Stream Processing** is provisioned automatically after Terraform completes:
   - Creates an ASP stream processing instance (SP10)
   - Registers connection entries (Kafka, Atlas cluster, two DLQ connections, Schema Registry)
   - Pre-creates required Kafka topics (`event_documents`, `completed_actions`, `zone_traffic_sink`, `anomalies_sink`)
   - Starts 5 stream processors: `event_publication_to_kafka`,
     `dispatch_log_ingestion`, `zone_traffic_ingestion`, `anomalies_ingestion`,
     `anomalies_enriched_ingestion` (merges the LLM anomaly explanation and
     Vector Search evidence chunks onto anomaly documents as they arrive)
   - Seeds 10 events into `events.calendar`
   - **Populates the knowledge base in Python:** each seeded event is embedded
     via the Voyage AI endpoint and upserted into `events.knowledge_base` by
     `populate_knowledge_base()` in `scripts/asp_setup.py`. (This replaces the
     former `event_knowledge_base_population` ASP processor, whose `$https`
     call to the Voyage endpoint fails with HTTP 400.)
5. **Flink streaming statements:** 7 statements are created via the Flink REST API:
   - `anomalies-enriched-ctas` (DDL): Creates the `anomalies_enriched` table
   - `completed-actions-ctas` (DDL): Creates the `completed_actions` table
   - `zone-traffic-sink-insert`: Sinks windowed traffic to MongoDB
   - `anomaly-detection-insert`: Runs `ML_DETECT_ANOMALIES` anomaly detection
   - `anomalies-enriched-insert`: RAG enrichment pipeline (embedding → vector search → LLM)
   - `anomalies-sink-insert`: Sinks detected anomalies to MongoDB (reads anomalies_per_zone directly)
   - `dispatch-insert`: Agent dispatch (reads directly from anomalies_per_zone)
6. **Initial data:** Pre-generated ride data is published to bootstrap the pipeline
7. **Mission Control:** The real-time Mission Control HUD launches automatically at http://localhost:8502 and opens in your browser (see [Watch it live in Mission Control](#10-watch-it-live-in-mission-control))

> **Manual fallback:** If ASP setup fails or you need to run it separately:
> ```bash
> uv run asp-setup \
>     --atlas-public-key <your-public-key> \
>     --atlas-private-key <your-private-key> \
>     --project-id <your-atlas-project-id> \
>     --cluster-name <your-cluster-name> \
>     --confluent-bootstrap-server <bootstrap-server> \
>     --confluent-api-key <confluent-api-key> \
>     --confluent-api-secret <confluent-api-secret> \
>     --voyage-api-key <your-voyage-api-key>
> ```

## Use Case Walkthrough

### Data Generation

The deploy script automatically publishes an initial batch of pre-generated ride data to bootstrap the pipeline. To replay the demo data or recover a stale pipeline, use the default local mode:

```bash
# reset pipeline and publish pre-generated ride data, no Docker required
uv run datagen

# legacy live streaming via ShadowTraffic, requires Docker
uv run datagen --shadowtraffic
```

The data generator produces a `ride_requests` stream: incoming boat ride requests with pickup zones and drop-off zones.

### 1. Verify zone traffic is flowing to Atlas

The deployment automatically writes windowed traffic aggregates into MongoDB. After data generation has been running for a few minutes, check the `analytics.zone_traffic` collection in Atlas:

```javascript
// In MongoDB Atlas Data Explorer or mongosh
use analytics
db.zone_traffic.find().sort({ window_start: -1 }).limit(5)
```

You should see 1-minute windowed aggregates with `zone`, `request_count`, `total_passengers`, and `total_revenue` fields.

### 2. Visualize anomaly detection

In the [Flink UI](https://confluen.cloud/go/flink), select your environment and open a SQL workspace. Verify that the anomaly detection pipeline is running:

```sql
SELECT * FROM anomalies_per_zone;
```

The deployment continuously detects anomalies using `ML_DETECT_ANOMALIES` across 1-minute tumbling windows and writes results to `anomalies_per_zone`. The model needs at least 15 one-minute windows of history per zone before it emits anomalies; the pre-generated data published during deploy provides that history, so you should see anomalies detected in the `French Quarter` zone within a minute or two of the DML statements reaching RUNNING.

### 3. Verify ASP pipelines are processing events

The ASP setup seeded 10 events into `events.calendar`. The five ASP processors handle streaming data automatically (`event_publication_to_kafka`, `dispatch_log_ingestion`, `zone_traffic_ingestion`, `anomalies_ingestion`, `anomalies_enriched_ingestion`):

**Knowledge base (seeded in Python during deploy):**

The knowledge base is populated at deploy time: `populate_knowledge_base()` embeds each seeded event via the Voyage AI endpoint and writes it to `events.knowledge_base`. Verify the documents carry embeddings:

```javascript
// Check that events have been embedded and stored with Voyage AI vectors
use events
db.knowledge_base.find({}, { event_name: 1, zone: 1, embedding: { $slice: 3 } })
```

Each document should have a 1024-dimension `embedding` array generated by Voyage AI, plus structured metadata fields (`event_name`, `zone`, `venue`, `expected_attendance`, `event_type`, `impact_level`).

**`event_publication_to_kafka` (Event Publication to Kafka):**

In the Flink UI, verify the `event_documents` topic received the published events:

```sql
SELECT * FROM event_documents;
```

**`dispatch_log_ingestion` (Dispatch Log Ingestion)** will activate after the agent dispatches boats (Step 6).

### 4. Test Voyage AI query embedding model

Verify the Flink Voyage AI integration:

```sql
SELECT * FROM TABLE(ML_PREDICT('voyage_query_embedding', 'test embedding'));
```

This should return a 1024-dimension float array from the `voyage-4` model via `ai.mongodb.com`. The dimensions match the Python-seeded documents in `events.knowledge_base`, ensuring vector search alignment.

### 5. Enrich anomalies with context using enhanced vector search

Once anomalies are detected and the knowledge base is populated, the RAG enrichment pipeline runs automatically. It uses `voyage_query_embedding` for query-time embeddings and searches the `documents_vectordb` table. The enriched results appear in the `anomalies_enriched` table:

```sql
SELECT * FROM anomalies_enriched;
```

The enrichment pipeline:
- Embeds each anomaly's context using `voyage_query_embedding`
- Performs `VECTOR_SEARCH_AGG` against the knowledge base
- Uses `llm_textgen_model` to generate human-readable explanations

### 6. Define and run the streaming agent

> **Note:** The deploy script now automatically creates the `dispatch-insert` statement, which reads directly from `anomalies_per_zone` and dispatches boats without waiting for RAG enrichment. This is the **parallel dispatch path**; it fires within seconds of anomaly detection.
>
> To exercise the loop on demand, run `uv run surge` (triggers a deterministic, window-aligned demand surge) and `uv run health` (verifies the whole pipeline). Windows close on event-time watermarks, so keep `uv run nudge --minutes 60 --heal` running during a live session to simulate baseline traffic — or run a one-shot `uv run nudge` after an idle period (details: [docs/TROUBLESHOOTING.md](docs/TROUBLESHOOTING.md#surge-fired-but-no-anomaly-ever-appears-idle-pipeline--watermark-stall)).

The agent tools and agent definition are created by Terraform (in the `agents` module). To inspect them in the Flink SQL workspace:

```sql
SHOW TOOLS;
SHOW AGENTS;
```

The tool definition:
```sql
CREATE TOOL mongodb_fleet
USING CONNECTION `mongodb-mcp-connection`
WITH (
  'type' = 'mcp',
  'allowed_tools' = 'get_vessel_catalog, dispatch_boats',
  'request_timeout' = '15'
);
```

```sql
CREATE AGENT `boat_dispatch_agent`
USING MODEL `mongodb_mcp_model`
USING PROMPT 'You are an intelligent boat dispatch coordinator for a riverboat ride-sharing service.

Your workflow:
1. ANALYZE the surge information provided (zone, time, request count, anomaly reason)
2. REVIEW the available vessels list using the get_vessel_catalog tool
3. SELECT appropriate boats to dispatch based on:
   - Proximity to the target zone
   - Boat capacity
   - Current availability
   - Surge magnitude (dispatch up to 8 boats for large surges)
4. USE the dispatch_boats tool to dispatch selected boats to the target zone.
   Pass the zone and an array of boats with vessel_id, new_zone, and new_availability.

5. FORMAT your final response with these THREE sections:

Dispatch Summary:
Due to the surge in demand in [zone] as a result of [event], we dispatched [n] additional boats from [list of zones].

Dispatch JSON:
{the dispatch_boats parameters you sent}

API Response:
{the response from the dispatch_boats tool}

CRITICAL INSTRUCTIONS:
- Dispatch boats from nearby zones first
- Dispatch more boats with larger capacities for big surges (up to 8 boats)
- Your response MUST contain the three labeled sections
- The dispatch JSON must be valid
- Always execute the dispatch and include the tool response
- Do NOT include any other explanatory text outside these three sections'
USING TOOLS `mongodb_fleet`
WITH (
  'max_iterations' = '10'
);
```

### 7. Verify the agent dispatch is running

The `dispatch-insert` statement is created automatically by `uv run deploy`. It reads directly from `anomalies_per_zone` (the parallel dispatch path):

```sql
-- View the running dispatch statement
SELECT * FROM completed_actions;
```

The dispatch INSERT reads anomaly data and passes it to `AI_RUN_AGENT`, which:
1. Queries `get_vessel_catalog` to see available boats
2. Reasons about which boats to dispatch based on zone, capacity, and surge magnitude
3. Calls `dispatch_boats` to execute the allocation
4. Returns a structured response with dispatch summary, JSON payload, and API response

> **Architecture note:** The dispatch reads from `anomalies_per_zone` directly (not `anomalies_enriched`). This is the parallel dispatch path: the agent acts immediately on raw anomaly data without waiting for the RAG enrichment step to complete.

View the agent's dispatch actions:

```sql
SELECT * FROM completed_actions;
```

If `dispatch-insert` is missing, FAILED, or skipped, check MCP before replaying data:

```bash
uv run health
./scripts/mcp_lightsail.sh deploy   # only if you use the Lightsail MCP fallback
uv run deploy --from-phase terraform
uv run deploy --from-phase flink_dml
```

The dispatch statement calls `AI_RUN_AGENT`, which authenticates to MongoDB MCP through Flink's `mongodb-mcp-connection`. If AWS SSO credentials expire or the MCP URL/token changes in `.env`, Flink still has the old deployed values until the Terraform phase refreshes the connections.

### 8. Verify dispatch log in Atlas

After the agent dispatches boats, the `dispatch_log_ingestion` ASP processor automatically captures the results in Atlas. It reads from the `completed_actions` Kafka topic using the Confluent Schema Registry for Avro deserialization.

```javascript
// In MongoDB Atlas Data Explorer or mongosh
use fleet
db.dispatch_log.find().sort({ dispatched_at: -1 }).limit(5)
```

You should see dispatch records with `pickup_zone`, `dispatch_summary`, `dispatch_json`, `api_response`, and `dispatched_at` timestamps.

> **Tip:** If `dispatch_log` remains empty while `completed_actions` has data in the Flink SQL shell, verify that the ASP `dispatch_log_ingestion` processor includes `schemaRegistry` in its `$source` stage.

### 9. Check anomalies in Atlas

The Flink anomaly sink (`anomalies-sink-insert`) continuously writes detected anomalies to Atlas. It reads directly from `anomalies_per_zone`, so anomalies reach Atlas even if the best-effort RAG enrichment statement fails:

```javascript
use analytics
db.zone_anomalies.find().sort({ window_time: -1 }).limit(5)
```

Each document lands with an `anomaly_reason` synthesized from the detection numbers (surge magnitude vs expected baseline). Shortly afterwards, once the best-effort RAG path (Step 5) completes, the `anomalies_enriched_ingestion` processor merges the LLM-generated explanation and the `top_chunk_*` vector-search evidence onto the same document, and Mission Control updates the anomaly card in place.

### 10. Pre-Demo Health Check

Before going live, verify credentials, MCP, Flink statements, ASP processors, and Atlas writes are all aligned:

```bash
aws sts get-caller-identity
./scripts/mcp_lightsail.sh deploy   # only if you use the Lightsail MCP fallback
uv run deploy --from-phase terraform
uv run health
```

Healthy output should include `dispatch-insert RUNNING`, all ASP processors `STARTED`, the MCP check `initialize returned 200`, and Kafka topics including `completed_actions`. After `uv run surge`, `fleet.dispatch_log` should become non-empty. If any AWS SSO or MCP token value changed, rerun the Terraform phase before `flink_dml`; Flink connections keep deployed credential values and do not automatically pick up new `.env` values.

Use `uv run datagen` only when you intentionally want to reset pipeline output collections and replay seed data. For demo-time dispatcher issues, first refresh MCP/credentials and recreate DML with the commands above.

### 11. Watch it live in Mission Control

`uv run deploy` launches **Mission Control**, the real-time HUD, at http://localhost:8502 (served by `uv run live`, the SSE sidecar in `scripts/live_server.py`). The page is a pure projection of MongoDB Atlas change streams: nothing on screen is staged client-side; every pulse, banner, and boat is driven by a document landing in Atlas.

If you set `CARTO_API_KEY` in `.env`, Mission Control uses a keyed CARTO Voyager basemap. The key is browser-visible by design because map tiles are requested from the browser.

What each area shows:

- **Dispatch map:** an animated deck.gl map of New Orleans; dispatched boats follow the Mississippi River centerline to their target zone.
- **Pipeline rail:** a sense → reason → act strip that pulses as traffic, anomalies, and dispatches land in Atlas.
- **Left panel tabs:** **Surges** (live surge queue), **Traffic** (per-zone request chart over 1-minute windows), **Events** (knowledge base cards from `events.knowledge_base`).
- **Agent reasoning panel:** why the surge was flagged (`anomaly_reason`), retrieved knowledge-base evidence chunks when the RAG enrichment path supplies them, and the resulting dispatch ACTION.
- **Stage banners:** `SURGE DETECTED` and `AGENT DISPATCHING` flash as the loop progresses.
- **KPI bar:** running counts along the bottom.
- **Status badge:** `LIVE` / `RECONNECTING` / `OFFLINE` reflects the SSE connection; the browser reconnects automatically.

A guided tour is built in: click the **? Tour** button (it auto-starts once per browser; append `?tour=0` to the URL to suppress it).

**Run the demo loop:**

```bash
uv run nudge --minutes 60 --heal   # keep this running in a separate terminal
uv run surge
```

This publishes a concentrated, window-aligned batch of ride requests. Within about one 1-minute window you should see the SURGE DETECTED banner, then the reasoning panel populate, then the AGENT DISPATCHING banner and boats moving on the map.

**Verify your deployment:** run `uv run health` for a full pipeline health report (Flink statements, ASP processors, Kafka topics, Atlas collections, MCP server). A Mission Control screenshot at http://localhost:8502 plus the `uv run health` output is your proof of a working deployment. If you closed the HUD, relaunch it with `uv run live`.

## Troubleshooting

<details>
<summary>Click to expand</summary>

- **No anomalies detected?** Check that data generation is running (`uv run datagen`). The model needs at least 15 one-minute windows of history per zone (~15 minutes of data); the pre-generated batch published during deploy provides that history, so the first anomaly should appear within 1-2 minutes of the detection statement running.

- **Surge detected but no dispatch?** Run `uv run health` and confirm `dispatch-insert RUNNING`, MCP `initialize returned 200`, `completed_actions` exists, and `dispatch_log_ingestion` is `STARTED`. If MCP is unhealthy or you recently changed AWS/MCP credentials, run `./scripts/mcp_lightsail.sh deploy` if using Lightsail, then `uv run deploy --from-phase terraform`, `uv run deploy --from-phase flink_dml`, `uv run nudge --minutes 60 --heal`, and `uv run surge`.

- **Empty `events.knowledge_base`?** The knowledge base is seeded in Python at deploy time (not by an ASP processor):
  1. Verify `TF_VAR_voyage_api_key` in `.env` is set and valid
  2. Verify the `events.calendar` collection has the 10 seed events
  3. Re-run `uv run asp-setup` (it re-runs `populate_knowledge_base()`)

- **Voyage AI embedding errors?** Verify your API key. Ensure Voyage AI is enabled on your Atlas project and the API key is valid.

- **Vector search returns no results?** The Atlas Vector Search index on `events.knowledge_base` may still be building. Check the index status in Atlas UI; it should show "READY". Also verify that embedding dimensions match (both the Python seeding step and Flink should produce 1024-dimension vectors from `voyage-4`).

- **`analytics.zone_traffic` not populating?** The pipeline needs the `ride_requests` table to have data flowing. Verify data generation is running and check the Flink statement status in the SQL workspace.

- **`dispatch_log_ingestion` not capturing dispatch logs?** The `completed_actions` Kafka topic must have data. This only happens after the agent successfully dispatches boats (Step 7). Check the topic in Confluent Cloud UI.

- **Error when running the RAG enrichment query?** `The window function requires the timecol is a time attribute type...`
  - Run this and retry:
  ```sql
  ALTER TABLE ride_requests
  MODIFY (WATERMARK FOR request_ts AS request_ts - INTERVAL '5' SECOND);
  ```

- `Runtime received bad response code 403` error?
  - Ensure you've activated the configured model in your AWS account. Default is Claude Sonnet 4.6 (via the `global.` cross-region inference profile). Check `TF_VAR_bedrock_model_id` in `.env`.

- **`/ by zero` error in anomalies-enriched-insert?** The anomaly detection model occasionally outputs `expected_requests = 0`. Pull the latest code; this is fixed with `NULLIF` protection.

- **Dispatch log empty but completed_actions has data?** The ASP `dispatch_log_ingestion` processor may have failed. Check its status in Atlas UI under Stream Processing and restart if needed.

- **Mission Control map says a CARTO API key is required?** Confirm `CARTO_API_KEY` is set in `.env`, restart `uv run live`, and hard-refresh the browser. Check `http://127.0.0.1:8502/api/bootstrap` includes `carto_raster_url`.

- **AWS role cannot deploy ECS MCP server?** Run `./scripts/mcp_lightsail.sh deploy` to host the same MongoDB MCP Server image on Amazon Lightsail. It writes `TF_VAR_mcp_server_url` and `TF_VAR_mcp_auth_token` to `.env`, so the next `uv run deploy` skips ECS MCP deployment.

For more detailed troubleshooting, see [docs/TROUBLESHOOTING.md](docs/TROUBLESHOOTING.md).

</details>

## Cleanup

```bash
uv run destroy
```

Choose your cloud provider when prompted. The destroy script will:

1. **Delete 7 Flink streaming statements** managed outside Terraform (via REST API)
2. **Delete Kafka topics** to prevent stale schema data on re-deploy
3. **Stop and delete ASP processors** and the ASP instance (if Atlas Admin API keys are in `.env`)
4. **Tear down MCP server** (ECS Express service)
5. **Destroy all Terraform resources** (Flink DDL resources, connections, tables)

If you used the Lightsail MCP fallback, also run:

```bash
./scripts/mcp_lightsail.sh destroy
```

> **Note:** Atlas collections (`events.knowledge_base`, `analytics.zone_traffic`, `fleet.dispatch_log`) are not managed by Terraform or ASP teardown. To remove them, use the Atlas UI or `mongosh`.

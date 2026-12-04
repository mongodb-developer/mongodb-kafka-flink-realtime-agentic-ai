# Agentic Apps on Real-Time Data with MongoDB Atlas, Kafka & Flink

Build a real-time AI agent with **MongoDB Atlas** as the operational ground truth. Atlas stores the fleet state, event context, anomaly history, dispatch action log, and the tool layer exposed through the MongoDB MCP Server. Kafka and Flink on Confluent Cloud provide the transport and stream compute that keep the agent running on live data.

<p align="center">
  <img src="./docs/images/Arch.png" width="768" alt="Real-time agentic AI architecture">
</p>

## What Makes This Agentic

When Flink SQL detects a demand surge, the system decides what to do on its own:

1. The LLM **queries the vessel catalog** through MongoDB MCP tool calls to see what boats are available
2. It **reasons about** proximity, capacity, and surge magnitude
3. It **decides** which boats to dispatch and how many, up to 8 for large surges
4. It **executes** the dispatch through MongoDB MCP, updating Atlas-backed fleet state

The agent runs in Flink SQL with `AI_RUN_AGENT` on Confluent Cloud. MongoDB Atlas is the source of operational state, vector context, and action records.

## Pipeline Architecture

![Architecture](docs/images/architecture.svg)

```
ride_requests -> [1-min window aggregation] -> [ML_DETECT_ANOMALIES]
                                                      |
                                              anomalies_per_zone
                                                 /           \
                              PATH A: Explain                 PATH B: Act
                              (RAG enrichment)                (Agent dispatch)
                                     |                              |
                         [Voyage AI embedding]               [AI_RUN_AGENT]
                         [Vector Search]                      /           \
                         [LLM explanation]           [get_vessel_catalog] [dispatch_boats]
                                     |                              |
                          anomalies_enriched                completed_actions
                                     |                              |
                         [Atlas Stream Processing]    [Atlas Stream Processing]
                                     |                              |
                      analytics.zone_anomalies          fleet.dispatch_log
```

**Path A** enriches anomalies with event context from `events.knowledge_base` for Mission Control.
**Path B** acts immediately on raw anomaly data. It does not wait for RAG enrichment to complete.

## Prerequisites

**macOS:**
```bash
brew install uv git python && brew tap hashicorp/tap && brew install hashicorp/tap/terraform && brew install --cask confluent-cli docker-desktop
```

**Windows:**
```powershell
winget install astral-sh.uv Git.Git Docker.DockerDesktop Hashicorp.Terraform ConfluentInc.Confluent-CLI Python.Python
```

**Accounts and credentials needed:**
- **MongoDB Atlas** M10+ cluster with Atlas Stream Processing and Voyage AI enabled
- **Atlas Admin API Key** with Project Owner permissions. In Atlas, open your project, then go to Security → Project Identity & Access → Applications → API Keys → Create API Key. Change the default Project Read Only permission to Project Owner, copy the private key immediately, and add your current IP to the key's API Access List.
- **Voyage AI API Key** from your Atlas project settings
- **Confluent Cloud** account with API key and secret
- **LLM Access:** AWS Bedrock API keys. For AWS SSO, use AWS access portal → your account → Command line or programmatic access, Option 1. Copy `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, and `AWS_SESSION_TOKEN` into `TF_VAR_aws_bedrock_access_key`, `TF_VAR_aws_bedrock_secret_key`, and `TF_VAR_aws_session_token`.
- **AWS credentials** for MongoDB MCP Server deployment to ECS Express Mode. `scripts/mcp_deploy.py` uses the AWS CLI, so set the same three AWS export lines in your shell or set `AWS_PROFILE` to an SSO profile.
- **Optional CARTO browser key** for Mission Control basemap tiles. Set `CARTO_API_KEY` in `.env` if you want the CARTO Voyager basemap without an API-key watermark.

AWS SSO credentials expire after about 12 hours. Refresh them and rerun `uv run deploy` because the Flink Bedrock connection keeps the values it was deployed with.

## Quick Start

```bash
git clone https://github.com/mongodb-developer/mongodb-kafka-flink-realtime-agentic-ai.git
cd mongodb-kafka-flink-realtime-agentic-ai
cp .env.example .env
confluent login
uv run deploy
```

Open `.env` before deploy and fill in any credentials you already have. The deploy wizard prompts for missing values and saves them back to `.env`.

For fully unattended runs when `.env` is already populated or all required credentials are exported as environment variables:

```bash
uv run deploy --non-interactive    # alias: -y
```

See [docs/CONFIGURATION.md](docs/CONFIGURATION.md#non-interactive-deploys) for required keys, exit codes, and CI/CD patterns.

The deploy wizard handles the complete setup:
- Deploys MongoDB MCP Server to AWS ECS Express Mode by default, or uses `TF_VAR_mcp_server_url` and `TF_VAR_mcp_auth_token` if you point it at an externally hosted MCP server such as the included Lightsail fallback helper
- Provisions Confluent Cloud infrastructure for Kafka, Flink, and Schema Registry
- Deploys 14+ Flink SQL DDL resources through Terraform
- Creates 7 Flink streaming statements through the REST API, 2 DDL and 5 DML
- Sets up Atlas Stream Processing with 5 processors
- Seeds the event knowledge base with 10 events across all zones
- Publishes initial ride data to bootstrap the pipeline
- Launches Mission Control on port 8502

### Mission Control

`uv run live` serves **Mission Control** at http://localhost:8502. It is a real-time HUD driven by MongoDB Atlas change streams: an animated dispatch map, a sense -> reason -> act pipeline rail, live surge cards, traffic charts, knowledge-base cards, agent reasoning, and stage banners when a surge is detected and the agent dispatches boats.

A built-in guided tour, opened with the `? Tour` button, walks through each panel. Trigger the loop on demand with `uv run surge`.

For a live demo, keep Mission Control and the watermark heartbeat running in separate terminals:

```bash
uv run live
uv run nudge --minutes 60 --heal
uv run surge
```

### Verify Your Deployment

Two commands prove the pipeline is up:

```bash
uv run health    # one-shot report: Flink statements, ASP processors, Kafka topics, Atlas collections
uv run surge     # trigger a demand surge and watch Mission Control react end to end
```

A healthy deployment shows `Overall: HEALTHY` from `uv run health`. Within a few minutes of `uv run surge`, Mission Control should show the full loop: `SURGE DETECTED`, agent reasoning with Vector Search evidence, `AGENT DISPATCHING`, and boats moving on the map. If anything reports unhealthy, see [docs/TROUBLESHOOTING.md](docs/TROUBLESHOOTING.md).

### Demo Readiness Checklist

Run this before a live demo or after changing AWS, Bedrock, or MCP settings:

```bash
aws sts get-caller-identity
./scripts/mcp_lightsail.sh deploy   # only if you use the Lightsail MCP fallback
uv run deploy --from-phase terraform
uv run health
uv run live
uv run nudge --minutes 60 --heal
uv run surge
```

The Terraform phase is important after credential or MCP token changes because Confluent Flink connections keep the values they were deployed with. If the Lightsail MCP token in `.env` changes but Flink's `mongodb-mcp-connection` is not refreshed, `dispatch-insert` cannot authenticate to MCP and agent dispatches will not land in `completed_actions` or `fleet.dispatch_log`.

> **Tip: keep the stream flowing.** Flink processes this pipeline on event-time watermarks, so a window only closes when later events arrive. Production traffic provides that continuously. A quickstart that is idle between manual surges does not. `uv run nudge --minutes 60 --heal` simulates baseline city traffic so surge windows close on schedule and the demo stays warm. Fired a surge into a quiet pipeline? A one-shot `uv run nudge` closes the pending window.

### Generate Or Replay Data

`uv run datagen` resets pipeline output collections and replays the seed data. Use it when you intentionally want a clean replay, not as the first demo-time fix. For dispatcher or MCP issues, prefer `uv run health`, `uv run deploy --from-phase terraform`, and `uv run deploy --from-phase flink_dml` first.

```bash
# Recommended workshop path: reset pipeline and publish pre-generated data (no Docker)
uv run datagen

# Legacy continuous streaming via ShadowTraffic (requires Docker)
uv run datagen --shadowtraffic
```

## Commands

| Command | Description |
|---------|-------------|
| `uv run deploy` | Interactive deployment wizard |
| `uv run deploy -y` | Non-interactive deploy, alias for `--non-interactive` |
| `uv run destroy` | Teardown all resources |
| `uv run datagen` | Reset the pipeline and publish pre-generated ride data without Docker |
| `uv run datagen --shadowtraffic` | Legacy continuous live data generation with ShadowTraffic and Docker |
| `uv run asp-setup` | Provision Atlas Stream Processing resources |
| `uv run mcp-deploy` | Deploy MongoDB MCP Server to ECS Express |
| `uv run mcp-deploy --destroy` | Tear down MongoDB MCP Server |
| `uv run live` | Launch Mission Control on port 8502 |
| `uv run surge` | Trigger a deterministic, window-aligned demand surge |
| `uv run nudge` | One-shot watermark advance for an idle pipeline |
| `uv run nudge --minutes N --heal` | Simulate baseline traffic and keep RAG enrichment running |
| `uv run publish_data --data-file <path> --force` | Publish ride data to Kafka |
| `uv run health` | Single-command pipeline health report |
| `uv run preflight` | Phase-aware connectivity probes |

## Configuration

The LLM model is configurable through `.env`:

```bash
# Default: Sonnet 4.6 via the cross-region 'global' inference profile
TF_VAR_bedrock_model_id='global.anthropic.claude-sonnet-4-6'

# Alternative: Haiku 4.5
TF_VAR_bedrock_model_id='anthropic.claude-haiku-4-5-20251001-v1:0'
```

The Voyage AI embedding endpoint is also configurable. The default points at MongoDB Atlas's hosted proxy:

```bash
# Default: MongoDB Atlas-hosted Voyage proxy
TF_VAR_voyage_api_endpoint='https://ai.mongodb.com/v1/embeddings'

# Alternative: direct Voyage AI endpoint
# TF_VAR_voyage_api_endpoint='https://api.voyageai.com/v1/embeddings'
```

See [docs/CONFIGURATION.md](docs/CONFIGURATION.md) for the full environment variable reference.

Mission Control can use a CARTO browser key for its basemap tiles:

```bash
CARTO_API_KEY='<your-carto-browser-key>'
```

The key is sent to the browser for tile requests, so use a browser-safe key and restrict it by origin in CARTO if available.

## MCP Fallback On Lightsail

If ECS Express Mode cannot create IAM roles in your AWS account, use the Lightsail helper to host the same MongoDB MCP Server image:

```bash
./scripts/mcp_lightsail.sh deploy
```

The helper reads secrets from `.env`, deploys a `mongodb-mcp` Lightsail container service, verifies `/mcp`, and writes `TF_VAR_mcp_server_url` plus `TF_VAR_mcp_auth_token` back to `.env`. After that, `uv run deploy` skips ECS MCP deployment and uses the Lightsail endpoint. To clean it up:

```bash
./scripts/mcp_lightsail.sh destroy
```

## Project Structure

```
scripts/
  deploy.py              Interactive deployment wizard
  destroy.py             Resource teardown
  mcp_deploy.py          MongoDB MCP Server ECS Express deployment
  mcp_lightsail.sh       Lightsail fallback for MongoDB MCP Server
  asp_setup.py           Atlas Stream Processing provisioning
  live_server.py         Mission Control server
  dashboard.py           Legacy Streamlit dashboard, manual use only
  datagen.py             Pipeline reset and ride data publishing
  pipeline_reset.py      Pipeline reset
  publish_data.py        Kafka data publisher
  common/                Shared utilities
terraform/
  core/                  Confluent Cloud infrastructure
  agents/                Flink SQL DDL resources
    sql/                 SQL templates for REST API-managed statements
mcp-server/
  Dockerfile             MCP server image
  proxy.mjs              Flink compatibility proxy
assets/data/             Pre-generated ride data
testing/e2e/             Offline tests
docs/
  ARCHITECTURE.md        System design and data flow explanation
  CONFIGURATION.md       Environment variable reference
  TROUBLESHOOTING.md     Common issues and fixes
```

## Documentation

| Document | Content |
|----------|---------|
| [WALKTHROUGH.md](WALKTHROUGH.md) | Step-by-step guide through the pipeline |
| [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) | System design, data flow, design decisions |
| [docs/CONFIGURATION.md](docs/CONFIGURATION.md) | Environment variables and Terraform settings |
| [docs/TROUBLESHOOTING.md](docs/TROUBLESHOOTING.md) | Common issues, error messages, and fixes |

## Cleanup

```bash
uv run destroy
```

This destroys resources in reverse order: Flink statements, Kafka topics, Atlas Stream Processing processors, MongoDB MCP Server, and Terraform infrastructure.

If you used the Lightsail MCP fallback, also run:

```bash
./scripts/mcp_lightsail.sh destroy
```

## Acknowledgments

This project is adapted from [mongodb-partners/mongodb-confluent-streaming-agents-qs](https://github.com/mongodb-partners/mongodb-confluent-streaming-agents-qs).

## License

Apache-2.0

# Step 04B: the whole chain from scratch, with local IaC

**Goal**: rebuild the full local pipeline from nothing, with the infrastructure created by code first,
then run producer, consumer and dbt by hand.

```
local IaC (Docker + topics) ──► producer ──► Redpanda ──► consumer ──► bronze ──► dbt ──► silver / gold
```

**Why this step.** Step 03 built the infrastructure by hand on purpose (to understand why each piece exists),
and step 04A learned dbt alone on frozen files. Here the pieces come together. Everything is still
**launched by hand**: automating the runs is step 05 (orchestration).

## Theory (to expand)

- **Infrastructure as Code (IaC)**: the infrastructure is described in files and created by code, not by
  commands typed once and forgotten. Declarative and **idempotent**: running it twice gives the same result.
- Real IaC tools for later: Terraform, Fabric deployment pipelines, Databricks Asset Bundles.
- Order: infrastructure first, then the code that runs on it.

## Exercise

**Part 0: infrastructure first, automated.** The step starts from scratch, as if nothing existed
(no container, no volume, no topics). Instead of the manual commands of step 03, the local
infrastructure is created by code: Docker (`docker compose up -d`) plus a local IaC script,
`local_iac_create_topics.sh`, that creates the topics with their settings and can be run any
number of times (idempotent). Separate file, NOT inside `docker-compose.yml`. The script is a
local-only stand-in for real IaC (Terraform, Fabric deployment) and says so in a comment at the top.

**Part 1: the chain, by hand.** Producer and consumer (copied from step 03) fill bronze; the dbt project
(copied from step 04A) builds silver and gold on live data. The scripts point to the IaC script instead of
repeating the topic settings.

_(details to be defined when we get here)_

## Status

To do. Needs steps 03 and 04A finished first.

## My notes

_(to fill in)_

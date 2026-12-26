<div align="center">

# 🛡️ Real-Time Fraud Prevention & Detection Platform
**Enterprise Architecture Documentation | C4 Model**

![Status](https://img.shields.io/badge/Status-Production-success?style=for-the-badge)
![Architecture](https://img.shields.io/badge/Architecture-Event--Driven%20%26%20Microservices-blue?style=for-the-badge)
![Pattern](https://img.shields.io/badge/Pattern-Lambda%20%2F%20Feature%20Store-orange?style=for-the-badge)
![C4 Model](https://img.shields.io/badge/Diagrams-C4%20Model-blueviolet?style=for-the-badge)

*A high-throughput, low-latency architecture designed to evaluate online transactions in real time by combining a dynamic Rule Engine with a multi-domain Streaming & Batch Feature Collection pipeline.*

---
</div>

## 📑 Table of Contents
- [Executive Summary](#-executive-summary)
- [1. C4 Level 1: System Context Diagram](#-1-c4-level-1-system-context-diagram)
- [2. C4 Level 2: Container Diagram](#-2-c4-level-2-container-diagram)
- [3. C4 Level 3: Deployment Diagram](#-3-c4-level-3-deployment-diagram)
- [4. Core Architectural Pillars](#-4-core-architectural-pillars)
- [5. Non-Functional Requirements (NFRs)](#-5-non-functional-requirements-nfrs)
- [6. Exporting Diagrams as Static Images](#-6-exporting-diagrams-as-static-images)

---

## 🎯 Executive Summary

This platform protects financial and transactional ecosystems by intercepting, scoring, and validating **OLTP (Online Transaction Processing)** requests in real time. It is strictly decoupled into two core bounded contexts:

1. **Data Collection & Feature Engineering Pipeline:** Ingests cross-domain events via queues and streams, executing both real-time streaming jobs and large-scale batch jobs to materialize fraud features (e.g., velocity checks, historical spend averages, device fingerprinting) into a low-latency Feature Store.
2. **Real-Time Rule Engine & Management UI:** Exposes high-performance REST APIs for synchronous transaction validation, leveraging the materialized features and dynamically configured business rules managed through an internal Risk Analyst UI.

---

## 🌐 1. C4 Level 1: System Context Diagram

The **Context Diagram** illustrates how the Fraud Prevention Platform interacts with external users (Risk Analysts, Customers via client channels) and neighboring enterprise domain systems.

```mermaid
C4Context
    title System Context Diagram - Fraud Prevention & Detection Platform

    Person(customer, "End Customer", "Initiates payments, transfers, or account activities.")
    Person(analyst, "Fraud / Risk Analyst", "Defines, tests, and manages fraud detection rules and investigates alerts.")

    System(fraudPlatform, "Fraud Prevention & Detection Platform", "Evaluates OLTP transactions in real-time using dynamic rules and cross-domain engineered features.")

    System_Ext(paymentGateway, "Payment Gateway / Core Banking", "Orchestrates online transactions and requires synchronous fraud approval/rejection.")
    System_Ext(domainSystems, "Upstream Domain Systems", "IAM, CRM, Card Management, and Ledger systems emitting domain events.")
    System_Ext(caseMgmt, "Case Management / Alerting", "Downstream system for manual review of flagged/suspicious transactions.")

    Rel(customer, paymentGateway, "Initiates transaction", "HTTPS / Mobile App")
    Rel(paymentGateway, fraudPlatform, "Validates transaction synchronously", "REST API / JSON")
    Rel(domainSystems, fraudPlatform, "Publishes domain events", "Kafka Streams / Message Queues")
    Rel(analyst, fraudPlatform, "Configures rules & thresholds", "HTTPS / Web UI")
    Rel(fraudPlatform, caseMgmt, "Emits fraud alerts & audit logs", "Async Event / Queue")

    UpdateLayoutConfig($c4ShapeInRow="3", $c4BoundaryInRow="1")
```

---

## 📦 2. C4 Level 2: Container Diagram

The **Container Diagram** zooms into the two major architectural parts: the **Rule Engine** and the **Data Collection Pipeline**, highlighting the internal data stores, APIs, UI, and processing engines.

```mermaid
C4Container
    title Container Diagram - Fraud Prevention & Detection Platform

    Person(analyst, "Fraud Analyst", "Manages rules via UI")
    System_Ext(paymentGateway, "Core Transaction System", "Requests OLTP validation")
    System_Ext(domainSystems, "Enterprise Domains", "Emits events across queues & streams")

    Container_Boundary(ruleEngineBoundary, "Part 1: Rule Engine & Management") {
        Container(ruleUI, "Rule Management UI", "React / TypeScript", "SPA allowing analysts to author, version, and simulate fraud rules.")
        Container(ruleAPI, "Validation & Rule Engine API", "Java / Spring Boot (or Go)", "Exposes synchronous REST APIs for OLTP validation & CRUD for rules.")
        ContainerDb(rulesDB, "Rules & Audit DB", "PostgreSQL", "Stores rule definitions, versions, metadata, and validation audit logs.")
    }

    Container_Boundary(dataCollectionBoundary, "Part 2: Data Collection & Feature Pipeline") {
        ContainerQueue(eventBus, "Event Broker & Queues", "Apache Kafka / RabbitMQ", "Buffers high-volume streams and domain queues.")
        Container(streamListeners, "Domain Stream & Queue Listeners", "Microservices (Spring / Python)", "Consumes multi-domain events and enriches OLTP feature sets.")
        Container(streamJobs, "Real-Time Streaming Jobs", "Apache Flink / Kafka Streams", "Computes sliding-window aggregations (e.g., txns in last 5 mins).")
        Container(batchJobs, "Batch Processing Jobs", "Apache Spark", "Runs scheduled aggregations on massive historical datasets.")
        ContainerDb(dataLake, "Raw & Historical Data Lake", "S3 / HDFS / Iceberg", "Stores massive historical datasets for batch feature generation.")
        ContainerDb(featureStore, "Online Feature Store", "Redis Cluster / Aerospike", "Sub-millisecond key-value store serving features to the Rule Engine.")
    }

    Rel(analyst, ruleUI, "Authors rules", "HTTPS")
    Rel(ruleUI, ruleAPI, "Manages rules", "REST / JSON")
    Rel(paymentGateway, ruleAPI, "1. Validate OLTP Txn", "REST / JSON (Low Latency)")
    Rel(ruleAPI, rulesDB, "Reads/Writes rules & logs", "JDBC")
    Rel(ruleAPI, featureStore, "2. Fetches real-time & batch features", "TCP / Redis Protocol")

    Rel(domainSystems, eventBus, "Publishes domain events", "AMQP / Kafka")
    Rel(eventBus, streamListeners, "Consumes events", "Consumer Groups")
    Rel(eventBus, streamJobs, "Streams events", "Kafka Protocol")
    Rel(streamListeners, featureStore, "Upserts domain features", "TCP")
    Rel(streamListeners, dataLake, "Archives raw events", "S3 API / Parquet")
    Rel(streamJobs, featureStore, "Updates rolling window features", "TCP")
    Rel(dataLake, batchJobs, "Reads massive datasets", "Spark I/O")
    Rel(batchJobs, featureStore, "Bulk-loads historical features", "Batch Upsert")

    UpdateLayoutConfig($c4ShapeInRow="3", $c4BoundaryInRow="2")
```

---

## ☁️ 3. C4 Level 3: Deployment Diagram

This **Deployment Diagram** illustrates how the platform is hosted in a highly available, cloud-native production environment using Kubernetes and managed data services.

```mermaid
C4Deployment
    title Deployment Diagram - Production Cloud Infrastructure

    Deployment_Node(cloud, "Cloud Provider (AWS / GCP / Azure)", "Multi-AZ Region") {

        Deployment_Node(k8s, "Kubernetes Cluster (EKS / GKE)", "Auto-scaling Compute Layer") {
            Container(uiPod, "Rule UI Ingress", "Nginx + React Static Assets", "Served behind CDN / Load Balancer")
            Container(apiPods, "Rule Engine API Pods", "HPA: 10-50 Replicas", "Stateless, horizontally scaled for OLTP traffic")
            Container(listenerPods, "Domain Listener Pods", "HPA: 5-30 Replicas", "Scales dynamically based on queue/topic lag")
            Container(flinkCluster, "Flink TaskManagers", "Stateful Stream Processing", "Handles stateful sliding windows")
        }

        Deployment_Node(dataPlane, "Managed Data & Messaging Plane", "Private VPC Subnets") {
            ContainerQueue(msk, "Managed Kafka / MQ", "Multi-AZ Cluster", "High-throughput event backbone")
            ContainerDb(redis, "Online Feature Store", "Redis Enterprise / Cluster", "In-memory, sharded for <5ms reads")
            ContainerDb(postgres, "RDS PostgreSQL", "Primary + Read Replicas", "ACID storage for rules & configs")
            ContainerDb(emr, "Managed Spark Cluster", "Ephemeral Job Nodes", "Triggered via Airflow for batch jobs")
            ContainerDb(s3, "Object Storage Data Lake", "S3 / GCS", "Petabyte-scale Parquet storage")
        }
    }

    Rel(uiPod, apiPods, "REST API", "Internal LB")
    Rel(apiPods, redis, "Feature Lookup", "< 3ms SLA")
    Rel(apiPods, postgres, "Rule Sync / Cache", "VPC Peering")
    Rel(msk, listenerPods, "Consumes Events", "VPC")
    Rel(msk, flinkCluster, "Streams Events", "VPC")
    Rel(listenerPods, redis, "Writes Features", "VPC")
    Rel(flinkCluster, redis, "Writes Windowed Features", "VPC")
    Rel(emr, s3, "Reads Historical Data", "VPC Endpoint")
    Rel(emr, redis, "Materializes Batch Features", "VPC")
```

---

## 🧩 4. Core Architectural Pillars

| Component | Primary Responsibility | Key Pattern / Strategy | Typical Latency SLA |
| :--- | :--- | :--- | :--- |
| **Rule Engine API** | Synchronous OLTP validation & scoring (`ALLOW`, `CHALLENGE`, `BLOCK`). | In-memory rule caching (hot-reload on UI publish) | **< 50ms** (P99) |
| **Rule Management UI** | Self-service rule authoring, A/B testing, and shadow mode simulation. | Versioned Rule DSL / Decision Trees | Interactive (UI) |
| **Stream & Queue Listeners** | Multi-domain event ingestion (Auth, Payments, KYC, Device). | Event-Driven Architecture (EDA) & Idempotent Consumers | **< 500ms** (Event-to-Store) |
| **Streaming Jobs** | Real-time velocity & behavioral aggregations (e.g., *txns per minute*). | Stateful Windowing (Tumbling / Sliding Windows) | **< 1–2s** |
| **Batch Jobs** | Deep historical aggregations over massive datasets (e.g., *90-day spend profile*). | Lambda / Feature Store Pattern | Hourly / Daily |

<details>
<summary><b>🔍 Click to expand: Typical Rule Evaluation Flow (OLTP Lifecycle)</b></summary>
<br>

1. **Request Interception:** The upstream payment gateway invokes `POST /api/v1/validate` with transaction payload (User ID, Amount, Merchant, IP, Device ID).
2. **Feature Enrichment:** The Rule Engine executes a parallel multi-get (`MGET`) against the **Online Feature Store** to retrieve both *real-time streaming features* (e.g., `txn_count_last_10m`) and *batch historical features* (e.g., `avg_daily_amount_90d`).
3. **Rule Evaluation:** The engine evaluates the enriched payload against the active, in-memory compiled rule set.
4. **Decision & Async Audit:** The API returns the decision (`ALLOW` / `BLOCK` / `REVIEW`) synchronously to the caller and asynchronously publishes the evaluation result to the audit log / alerting queue.

</details>

---

## ⚡ 5. Non-Functional Requirements (NFRs)

* **High Availability (HA):** Target **99.99%** uptime for the synchronous Rule Engine API with multi-AZ deployment and graceful degradation (fail-open or fallback to static rules if the Feature Store experiences latency spikes).
* **Decoupled Scalability:** Read/Write separation ensures that massive batch backfills or spikes in domain queue events never degrade the latency of the online transaction validation API.
* **Observability:** Distributed tracing (OpenTelemetry), rule hit-rate metrics (Prometheus/Grafana), and consumer lag alerting.

---

## 🖼️ 6. Exporting Diagrams as Static Images

GitHub natively renders the `mermaid` code blocks above as crisp SVG images when viewed on GitHub.com. 

If you also want to generate **standalone PNG/SVG image files** for presentations, documentation portals, or wikis, you can run the official Mermaid CLI (`mmdc`) from your terminal:

```bash
# Install Mermaid CLI
npm install -g @mermaid-js/mermaid-cli

# Export all diagrams inside README.md as SVG/PNG images
npx mmdc -i README.md -o docs/architecture-rendered.md -e png
```
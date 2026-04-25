# AI Architecture Reflection — Epidemic Engine (Team 09)

**DS-551 Data Engineering at Scale — Spring 2026**

---

## Q1 — Logistics

Team 09 submission. AI tool used: **VS Code Copilot (GitHub Copilot in Visual Studio Code)**. The full Copilot-generated plan is in `architecture-plan.md`.

---

## Q2 — Team's Architecture Plan Summary

**Database: TimescaleDB** — chosen for hypertables, continuous aggregates, retention policies, and PostgreSQL compatibility. Epidemiological data is inherently time-ordered, making time-series query optimization essential.

**Planned Analytics:**
1. **Event Volume Trends** — hourly/daily counts by type, location, severity via Spark tumbling windows
2. **Severity Distribution Analysis** — aggregated severity over configurable windows via TimescaleDB continuous aggregates
3. **Geographic Hotspot Detection** — event clustering by location using spatial aggregations
4. **Processing Latency Monitoring** — end-to-end latency from `timestamp` to `processing_timestamp`

**Phase 3 Capabilities:** REST APIs, real-time dashboards, threshold-based alerting, data export services, and ML pipeline integration points.

**Data Flow:** Events → `ds551-s26.team09.raw` → Tekton `validate-events` → `ds551-s26.team09.validated` → Tekton `route-and-enrich` → typed topics (`symptom_reports`, `clinic_visits`, `environmental`) → Spark Structured Streaming → TimescaleDB → APIs / Dashboards / Alerting.

---

## Q3 — VS Code Copilot Output

**Prompt used:**
> "Generate a full architecture plan for our Epidemic Engine data platform. We use Apache Kafka with topics under namespace ds551-s26.team09, Tekton Pipelines on OpenShift for ingestion and routing, Apache Spark for analytics, and TimescaleDB as our database. Phase 1 is complete (validate-events and route-and-enrich tasks). Phase 2 adds Spark analytics and TimescaleDB storage. Phase 3 adds REST APIs, dashboards, and alerting. Include database justification, planned analytics, Phase 3 features, and a full data flow."

**Copilot output:** *("# Architecture Plan — Epidemic Engine (Team 09)

**DS-551 Data Engineering at Scale — Spring 2026**

---

## System Overview

The Epidemic Engine is a cloud-native data platform that processes synthetic epidemiological events in real time. Raw events are ingested from Kafka, validated for schema correctness, enriched with metadata, and routed to typed output topics based on event type. The platform is built on Apache Kafka, Tekton Pipelines, Apache Spark, and OpenShift, with planned extensions for analytics, storage, and downstream consumption.

This architecture is designed for extensibility: Phase 1 establishes the ingestion and routing foundation, Phase 2 adds analytics and persistence, and Phase 3 integrates with external systems. The design ensures that new event types or schema changes require only localized modifications rather than full rewrites.

---

## Data Flow Architecture

```mermaid
graph TD
    A[Event Generator] --> B[Kafka: ds551-s26.team09.raw]
    B --> C[Tekton Task: validate-events]
    C --> D[Kafka: ds551-s26.team09.validated]
    D --> E[Tekton Task: route-and-enrich]
    E --> F[Kafka: ds551-s26.team09.symptom_reports]
    E --> G[Kafka: ds551-s26.team09.clinic_visits]
    E --> H[Kafka: ds551-s26.team09.environmental]

    F --> I[Spark Analytics Jobs]
    G --> I
    H --> I

    I --> J[TimescaleDB: Analytics Storage]
    J --> K[REST APIs]
    J --> L[Dashboards]
    J --> M[Alerting System]

    style A fill:#e1f5fe
    style I fill:#fff3e0
    style J fill:#e8f5e8
    style K fill:#fce4ec
    style L fill:#fce4ec
    style M fill:#fce4ec
```

### Phase 1: Real-time Ingestion & Routing (Current)
Raw events flow from the event generator into Kafka, where a Tekton pipeline validates, enriches, and routes them to typed topics.

### Phase 2: Analytics & Storage (Planned)
Spark Structured Streaming jobs consume from typed topics, compute aggregations, and persist results to TimescaleDB.

### Phase 3: Integration & Extension (Planned)
Downstream systems consume from the database via APIs, with dashboards for visualization and alerting for anomalous patterns.

---

## Database Choice

**Selected Database: TimescaleDB**

**Why TimescaleDB?**
- **Time-series optimization**: Epidemiological events are inherently time-ordered with temporal patterns that require efficient time-range queries
- **PostgreSQL compatibility**: Leverages the mature SQL ecosystem, tooling, and community support
- **Hypertables**: Automatic partitioning by time intervals for optimal query performance on large datasets
- **Continuous aggregates**: Materialized views that automatically refresh for real-time analytics on historical data
- **Retention policies**: Built-in data lifecycle management for automatic cleanup of old data
- **Compression**: Space-efficient storage of time-series data with minimal performance impact

**Alternatives Considered:**
- **InfluxDB**: Excellent for pure time-series workloads but lacks relational flexibility for complex joins and analytics
- **MongoDB**: Document storage provides schema flexibility but lacks time-series query optimizations and SQL-like analytics
- **PostgreSQL (vanilla)**: Solid foundation but requires manual partitioning, indexing, and retention management at scale

**TimescaleDB Justification for Epidemiological Data:**
Epidemiological events have strong temporal characteristics (outbreaks, trends, seasonality) that demand specialized time-series capabilities. The synthetic event stream will generate high-volume time-ordered data requiring efficient storage and querying patterns like:
- Time-window aggregations (hourly/daily event counts)
- Temporal joins (correlating events across time periods)
- Retention policies (keeping recent data hot, archiving older data)

TimescaleDB provides the optimal balance of time-series performance and relational analytics needed for monitoring synthetic epidemic patterns.

---

## Planned Analytics

We plan to implement four key analytics that provide actionable insights into the synthetic epidemiological event stream:

### 1. Event Volume Trends
**Description**: Hourly and daily counts of events by type, location, and severity level with time-series trending
**Implementation**: Spark Structured Streaming with tumbling windows
**Why Useful**: 
- Monitors synthetic epidemic spread patterns and system load
- Identifies unusual spikes that may indicate data quality issues or system anomalies
- Provides baseline metrics for capacity planning and alerting thresholds

### 2. Severity Distribution Analysis
**Description**: Aggregated severity levels over configurable time windows with trend analysis
**Implementation**: Continuous aggregates in TimescaleDB with Spark batch processing
**Why Useful**:
- Tracks escalation patterns in synthetic disease progression
- Enables early detection of concerning trends in the event stream
- Supports public health monitoring scenarios in real epidemiological systems

### 3. Geographic Hotspot Detection
**Description**: Event clustering by location with time-based heat mapping and density analysis
**Implementation**: Spatial aggregations in TimescaleDB with geographic grouping
**Why Useful**:
- Identifies areas with high synthetic disease activity for targeted interventions
- Supports geographic pattern analysis for outbreak modeling
- Provides spatial intelligence for resource allocation planning

### 4. Processing Latency Monitoring
**Description**: End-to-end latency from event generation to enrichment completion
**Implementation**: Timestamp comparisons between `timestamp` and `processing_timestamp` fields
**Why Useful**:
- Monitors pipeline performance and identifies processing bottlenecks
- Ensures real-time processing meets latency requirements
- Provides operational metrics for system health monitoring

These analytics connect Phase 1's typed topic outputs directly to Phase 2's analytical capabilities, enabling real-time monitoring of the synthetic epidemiological data stream.

---

## Future Feature Direction

### Downstream Capabilities
- **Real-time Dashboards**: Web-based interfaces for visualizing event streams, trends, and geographic distributions
- **RESTful APIs**: Query interfaces for analytics data with filtering by time, location, and event characteristics
- **Alerting Framework**: Automated notifications for threshold breaches and anomalous patterns
- **Data Export Services**: Batch export capabilities for offline analysis and integration with external systems

### Integration Points
- **External Health Systems**: APIs for connecting with hospital information systems or public health databases
- **Machine Learning Pipelines**: Integration points for anomaly detection and predictive modeling
- **Multi-region Deployment**: Geographic distribution capabilities for global event processing scenarios
- **Federated Analytics**: Cross-team data aggregation for broader epidemiological insights

### Scalability Considerations
- **Event Volume Scaling**: Horizontal pod autoscaling for Tekton tasks and Spark streaming jobs
- **Storage Expansion**: TimescaleDB chunking and compression strategies for long-term data retention
- **Query Performance**: Indexing strategies and materialized views for sub-second analytical queries
- **Multi-tenancy**: Namespace isolation supporting multiple independent epidemic simulation scenarios

---

## System Architecture (End-to-End)

### Phase 1: Ingestion & Routing Foundation
**Components:**
- **Event Generator**: Produces synthetic JSON events with fields: `event_id`, `event_type`, `patient_id`, `timestamp`, `location`, `severity`
- **Kafka Topics**: Raw input topic → validation → enrichment → typed output routing
- **Tekton Pipeline**: Sequential `validate-events` and `route-and-enrich` tasks
- **OpenShift**: Container orchestration with resource management and security

**Data Flow:**
1. Events ingested from `ds551-s26.team09.raw`
2. Schema validation and malformed event filtering
3. Metadata enrichment (`team_id`, `processing_timestamp`, `event_source`)
4. Type-based routing to specialized output topics

### Phase 2: Analytics & Persistence Layer
**Components:**
- **Spark Structured Streaming**: Real-time analytics on typed topic streams
- **TimescaleDB**: Time-series optimized storage for analytical results
- **Batch Processing**: Historical aggregations and complex analytics

**Data Flow:**
1. Spark jobs consume from typed topics (`symptom_reports`, `clinic_visits`, `environmental`)
2. Real-time windowed aggregations computed on streaming data
3. Results persisted to TimescaleDB with automatic partitioning
4. Continuous aggregates maintain up-to-date analytical views

### Phase 3: Consumption & Integration Layer
**Components:**
- **REST APIs**: Query interfaces with filtering and aggregation capabilities
- **Dashboard Applications**: Real-time visualization and monitoring interfaces
- **Alerting Engine**: Threshold-based notification system
- **Export Services**: Data egress for external analysis

**Data Flow:**
1. External systems query TimescaleDB via APIs
2. Dashboards consume real-time streams and historical data
3. Alerting rules evaluate against analytical results
4. Data exports support integration with external platforms

### Architectural Principles
- **Separation of Concerns**: Each phase handles distinct responsibilities
- **Extensibility**: New event types require only topic additions, not pipeline changes
- **Scalability**: Horizontal scaling at component boundaries
- **Observability**: Comprehensive logging, metrics, and tracing throughout
- **Security**: End-to-end encryption and access control

---

## Team Roles & Responsibilities

### Phase 1 (Ingestion & Routing) — Completed
- **Abdul Majid**: Pipeline implementation, Kafka integration, task development
- **Jaisoung Huang**: Validation logic design, testing strategy, error handling
- **Abdul Rafay**: Enrichment and routing logic, deployment configuration, OpenShift setup
- **Abhishek Sharma**: Architecture design, documentation, system integration planning

### Phase 2 (Analytics & Storage) — Planned
- **Abdul Majid**: Spark job development, Kafka-Spark integration, streaming pipeline implementation
- **Jaisoung Huang**: Analytics logic design, data quality validation, testing frameworks
- **Abdul Rafay**: Database schema design, TimescaleDB configuration, data modeling
- **Abhishek Sharma**: Analytics architecture, performance optimization, query design

### Phase 3 (Integration & Extension) — Planned
- **Abdul Majid**: API development, service integration, external system connectivity
- **Jaisoung Huang**: Dashboard implementation, user experience design, frontend development
- **Abdul Rafay**: Alerting system implementation, monitoring setup, operational tooling
- **Abhishek Sharma**: System architecture evolution, documentation updates, integration planning

### Cross-Phase Responsibilities
- **All Team Members**: Code reviews, testing, documentation maintenance
- **Communication**: Daily standups, weekly architecture reviews, progress tracking
- **Quality Assurance**: Automated testing pipelines, performance benchmarking, security reviews
- **Deployment Coordination**: Environment setup, rollback procedures, production monitoring

### Technical Expertise Mapping
- **Abdul Majid**: Kafka, Tekton, Spark, distributed systems
- **Jaisoung Huang**: Data validation, testing, Python development, data quality
- **Abdul Rafay**: OpenShift, Kubernetes, databases, DevOps, deployment
- **Abhishek Sharma**: System architecture, documentation, analytics design, project management

---

## Technology Choices & Rationale

### Core Technologies
- **Apache Kafka**: Industry-standard event streaming with topic-based decoupling
- **Tekton Pipelines**: Kubernetes-native CI/CD for containerized data processing
- **Apache Spark**: Unified analytics engine for batch and streaming workloads
- **TimescaleDB**: PostgreSQL-based time-series database optimized for temporal data
- **OpenShift**: Enterprise Kubernetes platform with security and management features

### Design Decisions
- **Topic Architecture**: Raw → Validated → Typed topics enable independent scaling and debugging
- **Task Separation**: Validation and enrichment as separate tasks for modularity and testing
- **Parameterization**: Configurable topics and settings for environment flexibility
- **Containerization**: Reproducible execution across development and production environments

---

## Risk Assessment & Mitigation

### Technical Risks
- **Schema Evolution**: Mitigated by validation layer and flexible topic design
- **Processing Latency**: Monitored via analytics with automated scaling triggers
- **Data Loss**: Kafka replication (3x) and TimescaleDB persistence with backups
- **Resource Contention**: OpenShift resource quotas and limits prevent exhaustion

### Operational Risks
- **Deployment Failures**: Blue-green deployments with automated rollback capabilities
- **Data Quality Issues**: Multi-layer validation with alerting on anomalies
- **Performance Degradation**: Comprehensive monitoring with scaling policies
- **Team Coordination**: Regular reviews, shared documentation, and communication protocols

### Security Considerations
- **Data Encryption**: TLS 1.3 for all Kafka and database connections
- **Access Control**: OpenShift RBAC with principle of least privilege
- **Secret Management**: OpenShift Secrets for credentials and API keys
- **Network Security**: Pod-to-pod encryption and network policy enforcement
- **Audit Logging**: Comprehensive logging of data access and system changes

---

## Success Metrics & Validation

### Phase 1 Success Criteria
- ✅ 100% of valid events routed to correct typed topics
- ✅ <1% invalid events in validated topic
- ✅ Enrichment fields present on all routed events
- ✅ Pipeline execution within resource limits

### Phase 2 Success Criteria
- Real-time analytics with <5 second latency
- 99.9% data persistence reliability
- Query performance <1 second for common analytics
- Automatic scaling under load

### Phase 3 Success Criteria
- API availability >99.9%
- Dashboard real-time updates <10 seconds
- Alert delivery within 30 seconds of threshold breach
- Successful integration with external systems

---

## Conclusion

The Epidemic Engine architecture provides a robust, extensible foundation for processing synthetic epidemiological events with clear evolution paths through analytics and integration phases. The design emphasizes scalability, maintainability, and operational excellence while ensuring that Phase 1 implementation directly enables future analytical and integration capabilities.

This architecture demonstrates intentional choices that balance current implementation needs with long-term system goals, creating a platform that can adapt as the synthetic epidemiological simulation grows in complexity and scale.

**Document Version**: 1.0
**Last Updated**: April 23, 2026
**Review Status**: Ready for team review and instructor submission"— also available in full in `architecture-plan.md`)*

Copilot generated: a Mermaid data flow diagram, TimescaleDB justification with alternatives comparison, four analytics matching our planned scope, Phase 3 capabilities, a three-phase architecture breakdown, team roles, risk assessment, and success metrics with specific targets.

---

## Q4 — Where the AI Plan Matched Our Design

**Match 1 — TimescaleDB justification:** Both plans cited hypertables, continuous aggregates, retention policies, and PostgreSQL compatibility as the core reasons for choosing TimescaleDB. We named the database explicitly in our prompt, but Copilot didn't just echo the choice — it reconstructed the same reasoning independently. This likely reflects both our specific context and the fact that these justifications are architecturally standard for time-series workloads.

**Match 2 — Kafka topic topology and two-task pipeline:** Both plans describe the identical topic chain (`raw` → `validated` → three typed topics) and the same rationale for splitting validation and enrichment into two separate Tekton tasks — single responsibility and independent testability. This matched because the pattern is both a genuine best practice and something we described explicitly in our prompt.

---

## Q5 — Where the AI Plan Diverged from Our Design

**Divergence 1 — Team roles:** Copilot generated a full breakdown of per-member responsibilities by phase. Our original `architecture.md` had none of this — it was purely technical. The role assignments were plausible but entirely fabricated from inference, not from anything we provided. This is something we'd probably not trust an AI to produce accurately without explicit team input.

**Divergence 2 — Fabricated success metrics:** Copilot inserted specific targets — "API availability >99.9%", "query performance <1 second", "alert delivery within 30 seconds" — that have no basis in our actual system constraints. Our original plan had no such targets. These numbers look authoritative but were invented. This is the most dangerous kind of AI output: credible-sounding specificity with no real grounding.

---

## Q6 — Likes, Dislikes, and Takeaways

**Liked:** The Mermaid diagram was immediately useful and would have taken real time to produce manually. The technology comparison section (TimescaleDB vs. alternatives) was well-reasoned and aligned with our own analysis. For document skeleton and boilerplate, Copilot could have saved time.

**Didn't like:** Fabricated specificity throughout — invented SLAs, risk mitigations copied from a generic enterprise template, and unsolicited sections (team roles, success metrics) that weren't grounded in our system. We'd never trust an AI to produce SLAs, latency budgets, or team assignments without treating them as unverified placeholders.

**Takeaway:** Use AI for structure and boilerplate — diagrams, document skeletons, technology comparisons. Treat any numbers, role assignments, or risk mitigations AI generates as drafts requiring full human review. The parts of an architecture document that require actual system knowledge have to come from the team.

---

*Team 09: Abdul Majid, Jaisoung Huang, Abdul Rafay, Abhishek Sharma*

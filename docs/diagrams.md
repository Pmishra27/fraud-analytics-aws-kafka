# Diagrams (Mermaid)

> Open on GitHub or VS Code to render.

## High-level Flowchart
```mermaid
flowchart LR
  A[Channels] --> B[API Gateway + WAF]
  B --> C[Scoring Service]
  C --> D[Rules Engine]
  C --> E[ML Model]
  C --> F[Online Features]
  C --> H{Decision}
  H --> I[Case Mgmt]
  H --> J[Kafka]
  J --> K[(S3 Data Lake)]
  K --> L[Airflow]
  L --> M[Feature Build + Training]
  M --> E
  E --> C
```

## Sequence (Scoring)
```mermaid
sequenceDiagram
  autonumber
  participant CH as Channel
  participant AP as API GW
  participant SV as Scoring
  participant FE as Features
  participant ML as Model
  participant RS as Rules
  participant CM as Case
  CH->>AP: /score
  AP->>SV: Forward
  SV->>FE: get()
  SV->>ML: predict()
  SV->>RS: evaluate()
  SV->>CM: create/update (if needed)
  SV-->>AP: decision
```

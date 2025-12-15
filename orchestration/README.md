```mermaid
flowchart LR
    A[Daily Feature Build] --> B[Weekly Train]
    B --> C[Serving]
    C --> D[Monitoring]

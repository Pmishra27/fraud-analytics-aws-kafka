# graph/neo4j_writer.py
from __future__ import annotations
import os
import logging
from typing import Dict, Any, Optional
from neo4j import GraphDatabase, basic_auth

log = logging.getLogger("graph.neo4j_writer")

class GraphWriter:
    def __init__(self) -> None:
        # Read env at init time (after load_dotenv has run in the app)
        uri = os.getenv("NEO4J_URI", "bolt://localhost:7687")
        user = os.getenv("NEO4J_USER", "neo4j")
        password = os.getenv("NEO4J_PASSWORD") or os.getenv("NEO4J_PASS") or ""
        database = os.getenv("NEO4J_DATABASE", "neo4j")

        self._driver = None
        self._db = database

        if not password:
            log.warning("NEO4J_PASSWORD not set; graph writes will be disabled.")
            return

        try:
            self._driver = GraphDatabase.driver(uri, auth=basic_auth(user, password))
            # quick connectivity check
            with self._driver.session(database=self._db) as s:
                s.run("RETURN 1")
            log.info("Neo4j driver connected: %s (db=%s)", uri, self._db)
        except Exception as e:
            log.warning("Neo4j not available (%s). Graph writes will be skipped.", e)
            self._driver = None

    def close(self) -> None:
        if self._driver:
            self._driver.close()

    def _run(self, cypher: str, **params):
        if not self._driver:
            raise RuntimeError("Neo4j driver not initialized")
        with self._driver.session(database=self._db) as s:
            return s.run(cypher, **params)

    # Run once at startup (idempotent)
    def init_schema(self) -> None:
        if not self._driver:
            return
        cypher = """
        CREATE CONSTRAINT account_id IF NOT EXISTS
        FOR (a:Account) REQUIRE a.id IS UNIQUE;
        CREATE CONSTRAINT txn_id IF NOT EXISTS
        FOR (t:Transaction) REQUIRE t.id IS UNIQUE;
        CREATE CONSTRAINT device_id IF NOT EXISTS
        FOR (d:Device) REQUIRE d.id IS UNIQUE;
        CREATE CONSTRAINT ip_addr IF NOT EXISTS
        FOR (i:Ip) REQUIRE i.addr IS UNIQUE;
        CREATE CONSTRAINT merchant_id IF NOT EXISTS
        FOR (m:Merchant) REQUIRE m.id IS UNIQUE;
        CREATE CONSTRAINT country_code IF NOT EXISTS
        FOR (c:Country) REQUIRE c.code IS UNIQUE;
        CREATE INDEX txn_ts IF NOT EXISTS FOR (t:Transaction) ON (t.ts);
        """
        with self._driver.session(database=self._db) as s:
            for stmt in [x.strip() for x in cypher.split(";") if x.strip()]:
                s.run(stmt)

    def upsert_event(self, evt: Dict[str, Any], feats: Optional[Dict[str, Any]] = None) -> None:
        if not self._driver:
            return
        feats = feats or {}
        with self._driver.session(database=self._db) as s:
            s.execute_write(_tx_upsert, evt, feats)

def _tx_upsert(tx, evt: Dict[str, Any], feats: Dict[str, Any]):
    tx.run("""
    // Account
    MERGE (a:Account {id:$evt.account_id})
      ON CREATE SET a.opened_at = datetime()
    SET a.txn_count_1h        = coalesce($feats.txn_count_1h, a.txn_count_1h),
        a.txn_sum_1h          = coalesce($feats.txn_sum_1h, a.txn_sum_1h),
        a.zscore_amount       = coalesce($feats.zscore_amount, a.zscore_amount),
        a.acct_age_days       = coalesce($feats.acct_age_days, a.acct_age_days),
        a.device_diversity_7d = coalesce($feats.device_diversity_7d, a.device_diversity_7d),
        a.features_ts         = datetime({epochMillis: coalesce($evt.ts, timestamp())});

    // Transaction
    MERGE (t:Transaction {id:$evt.txn_id})
      ON CREATE SET t.ts = datetime({epochMillis: $evt.ts})
    SET t.amount   = $evt.amount,
        t.channel  = toUpper(coalesce($evt.channel,'')),
        t.score    = coalesce($evt.score, 0.0),
        t.decision = coalesce($evt.decision, 'APPROVE'),
        t.reasons  = coalesce($evt.reasons, []);

    MERGE (a)-[:MADE]->(t);

    // Optional attachments
    WITH a,t,$evt AS e
    FOREACH (_ IN CASE WHEN e.device_id IS NULL OR e.device_id='' THEN [] ELSE [1] END |
      MERGE (d:Device {id:e.device_id})
      MERGE (t)-[:ON_DEVICE]->(d)
      MERGE (a)-[:USES_DEVICE]->(d)
    )
    FOREACH (_ IN CASE WHEN e.ip IS NULL OR e.ip='' THEN [] ELSE [1] END |
      MERGE (i:Ip {addr:e.ip})
      MERGE (t)-[:FROM_IP]->(i)
      MERGE (a)-[:SEEN_AT_IP]->(i)
    )
    FOREACH (_ IN CASE WHEN e.geo_country IS NULL OR e.geo_country='' THEN [] ELSE [1] END |
      MERGE (c:Country {code:e.geo_country})
      MERGE (t)-[:IN_COUNTRY]->(c)
    );
    """, evt=evt, feats=feats)

CREATE TABLE IF NOT EXISTS tenio_world (
  world_id VARCHAR(128) PRIMARY KEY
);
CREATE TABLE IF NOT EXISTS tenio_world_worker (
  world_id VARCHAR(128) NOT NULL,
  worker_id VARCHAR(128) NOT NULL,
  capacity INTEGER NOT NULL,
  expires_at BIGINT NOT NULL,
  PRIMARY KEY (world_id, worker_id),
  FOREIGN KEY (world_id) REFERENCES tenio_world(world_id)
);
CREATE TABLE IF NOT EXISTS tenio_world_zone (
  world_id VARCHAR(128) NOT NULL,
  zone_id VARCHAR(128) NOT NULL,
  worker_id VARCHAR(128) NOT NULL,
  epoch BIGINT NOT NULL,
  expires_at BIGINT NOT NULL,
  ready BOOLEAN NOT NULL,
  PRIMARY KEY (world_id, zone_id),
  FOREIGN KEY (world_id, worker_id) REFERENCES tenio_world_worker(world_id, worker_id)
);
CREATE INDEX IF NOT EXISTS tenio_world_zone_worker
  ON tenio_world_zone(world_id, worker_id, expires_at);
CREATE TABLE IF NOT EXISTS tenio_world_entity (
  world_id VARCHAR(128) NOT NULL,
  entity_id BIGINT NOT NULL,
  zone_id VARCHAR(128) NOT NULL,
  revision BIGINT NOT NULL,
  deleted BOOLEAN NOT NULL,
  payload BYTEA NOT NULL,
  arrival_id VARCHAR(36),
  PRIMARY KEY (world_id, entity_id),
  FOREIGN KEY (world_id, zone_id) REFERENCES tenio_world_zone(world_id, zone_id)
);
CREATE INDEX IF NOT EXISTS tenio_world_entity_zone
  ON tenio_world_entity(world_id, zone_id, entity_id);
CREATE INDEX IF NOT EXISTS tenio_world_entity_arrival
  ON tenio_world_entity(world_id, zone_id, arrival_id, entity_id);
CREATE TABLE IF NOT EXISTS tenio_world_transfer (
  world_id VARCHAR(128) NOT NULL,
  request_id VARCHAR(36) NOT NULL,
  entity_id BIGINT NOT NULL,
  source_zone VARCHAR(128) NOT NULL,
  source_worker VARCHAR(128) NOT NULL,
  source_epoch BIGINT NOT NULL,
  target_zone VARCHAR(128) NOT NULL,
  expected_revision BIGINT NOT NULL,
  result_revision BIGINT NOT NULL,
  payload_hash VARCHAR(64) NOT NULL,
  PRIMARY KEY (world_id, request_id),
  FOREIGN KEY (world_id) REFERENCES tenio_world(world_id)
);

ALTER TABLE tenio_world ADD COLUMN IF NOT EXISTS active_layout VARCHAR(128);

ALTER TABLE tenio_world_zone ADD COLUMN IF NOT EXISTS released_at BIGINT;

-- 0005_epoch_checkpoints: one row per shard group's checkpoint at the end of an epoch,
-- as tari_indexer v0.57.0 serves it (GET /epoch-checkpoints/latest/shard-groups,
-- EpochCheckpointEntry in clients/tari_indexer_client/src/types.rs; tari-ootle
-- v0.57.0, 015986c). The end-of-epoch block header (height, block id, proposer,
-- merkle roots) is only inside the entry's CBOR-encoded `checkpoint`, which the
-- explorer does not decode: this table keeps the fields the JSON serves, plus the
-- explorer's own SHA-256 of the served CBOR bytes as the checkpoint's identity.
-- Nothing here is verified against the epoch's committee.
--
-- Upstream never replaces a stored checkpoint, so a row is written once and never
-- updated: first_seen_at is when the explorer first saw it.
--
-- The shard group CHECKs mirror the library's ShardGroup decoding (start <=
-- end_inclusive <= 256), so no entry it accepts is refused here.
CREATE TABLE IF NOT EXISTS epoch_checkpoints (
    epoch                         BIGINT      NOT NULL CHECK (epoch >= 0),
    shard_group_start             INTEGER     NOT NULL CHECK (shard_group_start >= 0),
    shard_group_end_inclusive     INTEGER     NOT NULL,
    checkpoint_sha256             TEXT        NOT NULL CHECK (checkpoint_sha256 ~ '^[0-9a-f]{64}$'),
    next_epoch_validator_set_hash TEXT        NULL CHECK (next_epoch_validator_set_hash ~ '^[0-9a-f]{64}$'),
    first_seen_at                 TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (epoch, shard_group_start, shard_group_end_inclusive),
    CHECK (shard_group_start <= shard_group_end_inclusive AND shard_group_end_inclusive <= 256)
);

-- Against a v0.57 indexer the pre-0005 explorer decoded an all-zero checkpoint header
-- and wrote this row on every tick: the SHA-256 of "0|0|0|0|0||||||", height 0,
-- epoch 0. It never described a block. A pre-0005 explorer still running after
-- another binary applied this migration writes it again; nothing reads ootle_blocks
-- once the server serves epoch checkpoints, so that copy is harmless.
DELETE FROM ootle_blocks
 WHERE block_id = '1fb974657b9fa43283a1e393df71a3caa15bb998e8ccb085e06ca7646b83cdb0'
   AND height = 0
   AND epoch = 0;

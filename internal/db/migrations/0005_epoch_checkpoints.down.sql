-- Reverts 0005_epoch_checkpoints. The synthetic ootle_blocks row 0005 deleted is not
-- restored: it never described a block.
DROP TABLE IF EXISTS epoch_checkpoints;

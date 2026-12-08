package bootstrap

import (
	"context"
	"in-memory-key-value-db/internal/config"
	"in-memory-key-value-db/internal/database/storage/snapshots"
	"in-memory-key-value-db/internal/database/storage/wal"

	"go.uber.org/fx"
)

type checkPoint interface {
	Checkpoint() <-chan wal.CheckpointReply
}

func registerSnapshotHooks(lc fx.Lifecycle, s *snapshots.Snapshot, cfg *config.Config, change ChangeChan, forcedFlush ForcedFlush, checkPoint checkPoint, gate Gate) {
	ctx, cancel := context.WithCancel(context.Background())
	lc.Append(fx.Hook{
		OnStart: func(context.Context) error {
			go func() {
				s.Fork(ctx, cfg, change, forcedFlush, checkPoint, gate)
			}()

			return nil
		},
		OnStop: func(context.Context) error {
			cancel()
			return nil
		},
	})
}

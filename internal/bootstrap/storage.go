package bootstrap

import (
	"context"
	"fmt"
	"in-memory-key-value-db/internal/database/storage/expiry"
	inmemory "in-memory-key-value-db/internal/database/storage/in_memory"
	"in-memory-key-value-db/internal/database/storage/snapshots"
	"in-memory-key-value-db/internal/database/storage/wal"

	"go.uber.org/fx"
)

func registerStorageHooks(lc fx.Lifecycle, dumper *snapshots.HashBasedPartitionDumper, w *wal.WAL, engine *inmemory.HashBasedPartitionMapEngine, flush ForcedFlush, expiryWorker *expiry.Worker) {
	ctx, cancel := context.WithCancel(context.Background())
	lc.Append(fx.Hook{
		OnStart: func(context.Context) error {
			if err := dumper.Load(); err != nil {
				return fmt.Errorf("load snapshot: %w", err)
			}
			if err := w.Replay(engine.Apply); err != nil {
				return fmt.Errorf("replay wal: %w", err)
			}
			w.Start(ctx, flush)
			engine.StartEviction(ctx)
			go expiryWorker.Run(ctx, engine)
			return nil
		},
		OnStop: func(context.Context) error { cancel(); return nil },
	})
}

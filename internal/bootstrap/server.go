package bootstrap

import (
	"context"
	"in-memory-key-value-db/internal/database/network"

	"go.uber.org/fx"
	"go.uber.org/zap"
)

func registerTCPServerHooks(lc fx.Lifecycle, l *zap.Logger, srv *network.TCPServer, handler network.Handler) {
	ctx, cancel := context.WithCancel(context.Background())
	lc.Append(fx.Hook{
		OnStart: func(context.Context) error {
			go func() {
				if err := srv.Start(ctx, handler); err != nil {
					l.Error("tcp server stopped", zap.Error(err))
				}
			}()
			return nil
		},
		OnStop: func(context.Context) error {
			cancel()
			return nil
		},
	})
}

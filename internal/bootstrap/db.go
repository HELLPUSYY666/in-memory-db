package bootstrap

import (
	"fmt"
	"in-memory-key-value-db/internal/config"
	"in-memory-key-value-db/internal/database/compute"
	"in-memory-key-value-db/internal/database/network"
	"in-memory-key-value-db/internal/database/storage"
	"in-memory-key-value-db/internal/database/storage/expiry"
	inmemory "in-memory-key-value-db/internal/database/storage/in_memory"
	"in-memory-key-value-db/internal/database/storage/snapshots"
	"in-memory-key-value-db/internal/database/storage/wal"
	"in-memory-key-value-db/internal/logger"
	"os"
	"sync"

	"go.uber.org/fx"
	"go.uber.org/fx/fxevent"
	"go.uber.org/zap"
)

type ChangeChan chan struct{}
type ForcedFlush chan struct{}
type ExpiryEvent chan expiry.ExpiryEvent
type Gate *sync.RWMutex

func newChangeChan() ChangeChan   { return make(ChangeChan, 100) }
func newForcedChan() ForcedFlush  { return make(ForcedFlush, 1) }
func newExpiryEvent() ExpiryEvent { return make(chan expiry.ExpiryEvent, 100) }
func newGate() Gate               { return &sync.RWMutex{} }
func newDumper(cfg *config.Config, engine *inmemory.HashBasedPartitionMapEngine, w *wal.WAL) *snapshots.HashBasedPartitionDumper {
	return snapshots.NewHashBasedPartitionDumper(cfg.Engine.Snapshot.DataDir, cfg.Engine.Snapshot.DBFileName, engine, w)
}
func newCompute(s compute.Storage, l *zap.Logger, wal *wal.WAL, changeChan ChangeChan, expiryEvent ExpiryEvent, gate Gate) *compute.Compute {
	return compute.NewCompute(s, l, wal, changeChan, expiryEvent, gate)
}
func openOSFile(name string, flag int, perm os.FileMode) (wal.FileInterface, error) {
	return os.OpenFile(name, flag, perm)
}

func cacheConfig(cfg *config.Config) *config.CacheConfig { return &cfg.Cache }

func openOSFileFunction() func(name string, flag int, perm os.FileMode) (wal.FileInterface, error) {
	return openOSFile
}

func walAsEngineLog(w *wal.WAL) inmemory.LogEvent      { return w }
func walAsSegmentDeleter(w *wal.WAL) snapshots.Deleter { return w }
func walAsCheckPoint(w *wal.WAL) checkPoint            { return w }
func engineAsSnapshotable(dumper *snapshots.HashBasedPartitionDumper) snapshots.Snapshotable {
	return dumper
}

func newExpiryWorker(l *zap.Logger, expiryEvent ExpiryEvent) *expiry.Worker {
	return expiry.NewWorker(l, expiryEvent)
}
func hashBasedPartitionMapAsEngine(e *inmemory.HashBasedPartitionMapEngine) storage.Engine { return e }

func storageAsCompute(s *storage.Storage) compute.Storage { return s }

func httpHandler(compute *compute.Compute) network.Handler {
	handler := func(request []byte) []byte {
		response, err := compute.Handle(string(request))
		if err != nil {
			return fmt.Appendf(nil, "err: %v", err)
		}
		return []byte(response)
	}
	return handler
}

func NewDB() *fx.App {
	return fx.New(fx.WithLogger(func(l *zap.Logger) fxevent.Logger {
		return &fxevent.ZapLogger{Logger: l}
	}),
		addOptions(),
	)
}

func addOptions() fx.Option {
	return fx.Options(
		fx.Provide(providers...),
		fx.Invoke(func(*compute.Compute, *snapshots.Snapshot, *network.TCPServer) {}),
		fx.Invoke(registerStorageHooks),
		fx.Invoke(registerSnapshotHooks),
		fx.Invoke(registerTCPServerHooks),
	)
}

var providers = []any{
	config.MustLoad,
	walAsCheckPoint,
	openOSFileFunction,
	cacheConfig,
	inmemory.NewCache,
	logger.SetupLogger,
	walAsEngineLog,
	hashBasedPartitionMapAsEngine,
	storageAsCompute,
	newExpiryWorker,
	newChangeChan,
	newForcedChan,
	newExpiryEvent,
	newGate,
	wal.NewWAL,
	httpHandler,
	newCompute,
	engineAsSnapshotable,
	newDumper,
	inmemory.NewHashBasedPartitionMapEngine,
	walAsSegmentDeleter,
	network.NewTCPServer,
	snapshots.NewSnapshot,
	storage.NewStorage,
}

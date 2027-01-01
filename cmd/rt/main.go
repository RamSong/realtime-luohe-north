package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/RamSong/realtime-luohe-north/internal/config"
	"github.com/RamSong/realtime-luohe-north/internal/core"
	"github.com/RamSong/realtime-luohe-north/internal/room"
	"github.com/RamSong/realtime-luohe-north/internal/transport"
	"github.com/RamSong/realtime-luohe-north/internal/wire"
)

func main() {
	path := flag.String("env-file", "", "configuration file (default ./.env if present)")
	version := flag.Bool("version", false, "print build and protocol version")
	flag.Parse()
	if *version {
		fmt.Println("campus-realtime 0.1.0-dev", wire.Protocol)
		return
	}
	cfg, err := config.Load(*path)
	if err != nil {
		slog.Error(err.Error())
		os.Exit(1)
	}
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: cfg.Level})))
	if err = run(cfg); err != nil {
		slog.Error("listener failed")
		os.Exit(1)
	}
}
func run(cfg config.Config) error {
	ln, err := net.Listen("tcp", cfg.Listen)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	drain := make(chan os.Signal, 1)
	signal.Notify(drain, syscall.SIGUSR1)
	defer signal.Stop(drain)
	api := core.New(cfg.Core, cfg.ID, cfg.Key)
	r := room.New(cfg.ID, cfg.Max)
	ws := transport.New(r, api, cfg.Origin)
	srv := http.Server{Handler: ws, ReadHeaderTimeout: 5 * time.Second, IdleTimeout: 60 * time.Second, MaxHeaderBytes: 8192, ErrorLog: log.New(io.Discard, "", 0)}
	loop, cancel := context.WithCancel(context.Background())
	defer cancel()
	var workers sync.WaitGroup
	workers.Go(func() { r.Run(loop) })
	workers.Go(func() { r.Control(loop, api) })
	if cfg.Share {
		workers.Go(func() { r.Share(loop, api) })
	}
	exited := make(chan error, 1)
	go func() { exited <- srv.Serve(ln) }()
	stats := time.NewTicker(time.Minute)
	defer stats.Stop()
	slog.Info("starting", "server", cfg.ID)
	running := true
	for running {
		select {
		case <-ctx.Done():
			running = false
		case <-drain:
			r.Drain()
			slog.Info("draining")
		case <-stats.C:
			slog.Info("room", "online", len(r.View().Leases), "ticks", r.Stats.Ticks.Load(), "bytes", r.Stats.Bytes.Load(), "rejected", r.Stats.Rejected.Load(), "corrections", r.Stats.Corrections.Load(), "dropped", r.Stats.Dropped.Load())
		case err = <-exited:
			running = false
		}
	}
	r.Drain()
	deadline, finish := context.WithTimeout(context.Background(), 10*time.Second)
	defer finish()
	cancel()
	var shutdown sync.WaitGroup
	shutdown.Go(func() { srv.Shutdown(deadline) })
	workers.Wait()
	r.Final(deadline, api)
	ws.Shutdown(deadline)
	shutdown.Wait()
	slog.Info("stopped")
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

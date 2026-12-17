package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	port := flag.Int("port", 8048, "local TCP port")
	items := flag.String("items", "camera,mic,light,tripod,recorder", "comma-separated inventory")
	ttl := flag.Duration("hold", 90*time.Second, "pickup deadline after a bundle becomes available")
	path := flag.String("journal", "kitquay.journal", "local append log (empty for an in-memory desk)")
	flag.Parse()
	policy, err := newPolicy(strings.Split(*items, ","), ttl.Milliseconds())
	if err != nil {
		return err
	}
	if *port < 0 || *port > 65535 {
		return errors.New("invalid port")
	}
	listener, err := net.Listen("tcp4", fmt.Sprintf("127.0.0.1:%d", *port))
	if err != nil {
		return err
	}
	defer listener.Close()
	var writer sink
	q := newQueue(policy)
	if *path != "" {
		j, restored, err := openJournal(*path, policy)
		if err != nil {
			return err
		}
		defer j.Close()
		if j.repairedBytes != 0 {
			log.Printf("discarded %d bytes of an unfinished final append", j.repairedBytes)
		}
		writer, q = j, restored
	}
	s := newEngine(q, writer, time.Now)
	if err := s.Tick(); err != nil {
		return err
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	srv := &http.Server{
		Handler: api(s), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second,
		IdleTimeout: 30 * time.Second, WriteTimeout: 10 * time.Second, MaxHeaderBytes: 16 * 1024,
		BaseContext: func(net.Listener) context.Context { return ctx },
	}
	log.Printf("KitQuay on http://%s · revision %d", listener.Addr(), q.revision)
	stopped := make(chan error, 1)
	go func() { stopped <- srv.Serve(listener) }()
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case err := <-stopped:
			if errors.Is(err, http.ErrServerClosed) {
				return nil
			}
			return err
		case <-ticker.C:
			if err := s.Tick(); err != nil {
				log.Print(err)
				cancel()
			}
		case <-ctx.Done():
			shutdown, done := context.WithTimeout(context.Background(), 5*time.Second)
			defer done()
			if err := srv.Shutdown(shutdown); err != nil {
				return err
			}
			return s.Tick()
		}
	}
}

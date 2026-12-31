// Command bbolt-trial is a benchmark-only process around one bbolt file, for the
// storage trial's Rust adapter. It serves fixed JSON routes on a Unix socket and
// has no network listener. Socket permissions are not authorization: whoever
// reaches the socket can name any tenant. Not part of the product.
package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"time"
)

const (
	maxRequestBytes = 16 << 20
	maxInFlight     = 8
)

type request struct {
	Tenant string `json:"tenant"`
	Signal string `json:"signal"`
	Batch  string `json:"batch"`
	Rows   []row  `json:"rows"`
	Trace  []byte `json:"trace"`
	ID     string `json:"id"`
	window
	Limit int `json:"limit"`
}

// handler serves the fixed routes. fatal is called when a commit fails: the
// process must not go on answering after that.
func handler(s *store, fatal func(error)) http.Handler {
	slots := make(chan struct{}, maxInFlight)
	mux := http.NewServeMux()
	route := func(path string, run func(*request) (any, error)) {
		mux.HandleFunc("POST "+path, func(w http.ResponseWriter, r *http.Request) {
			select {
			case slots <- struct{}{}:
				defer func() { <-slots }()
			default:
				http.Error(w, "busy", http.StatusServiceUnavailable)
				return
			}
			var in request
			decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxRequestBytes))
			decoder.DisallowUnknownFields()
			if err := decoder.Decode(&in); err != nil {
				http.Error(w, "invalid request", http.StatusBadRequest)
				return
			}
			out, err := run(&in)
			switch {
			case err == nil:
				w.Header().Set("content-type", "application/json")
				_ = json.NewEncoder(w).Encode(out)
			case errors.Is(err, errInvalid):
				http.Error(w, err.Error(), http.StatusBadRequest)
			case errors.Is(err, errConflict):
				http.Error(w, err.Error(), http.StatusConflict)
			case errors.Is(err, errTooLarge):
				http.Error(w, err.Error(), http.StatusRequestEntityTooLarge)
			case errors.Is(err, errCommit):
				fatal(err)
			default:
				log.Print(err)
				http.Error(w, "store error", http.StatusInternalServerError)
			}
		})
	}
	route("/write", func(in *request) (any, error) {
		replayed, err := s.write(in.Tenant, in.Signal, in.Batch, in.Rows)
		return map[string]bool{"replayed": replayed}, err
	})
	route("/range", func(in *request) (any, error) {
		return s.timeRange(in.Tenant, in.Signal, in.window, in.Limit)
	})
	route("/trace", func(in *request) (any, error) {
		return s.trace(in.Tenant, in.Signal, in.Trace, in.window, in.Limit)
	})
	route("/record", func(in *request) (any, error) {
		return s.record(in.Tenant, in.Signal, in.ID, in.window, in.Limit)
	})
	mux.HandleFunc("GET /ready", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("content-type", "application/json")
		_ = json.NewEncoder(w).Encode(s.settings())
	})
	return mux
}

func serve(path, socket string) error {
	s, err := openStore(path, false)
	if err != nil {
		return err
	}
	if err := os.Remove(socket); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	listener, err := net.Listen("unix", socket)
	if err != nil {
		return err
	}
	if err := os.Chmod(socket, 0o600); err != nil {
		return err
	}
	// The parent holds stdin open: its end means the parent is gone.
	go func() {
		_, _ = io.Copy(io.Discard, os.Stdin)
		os.Exit(3)
	}()
	server := &http.Server{
		Handler:           handler(s, func(err error) { log.Fatal(err) }),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       30 * time.Second,
	}
	return server.Serve(listener)
}

func run(args []string) error {
	usage := errors.New("usage: bbolt-trial serve -db <file> -socket <path> | check -db <file>")
	if len(args) == 0 {
		return usage
	}
	flags := flag.NewFlagSet(args[0], flag.ContinueOnError)
	db := flags.String("db", "", "database file")
	socket := flags.String("socket", "", "Unix socket")
	if err := flags.Parse(args[1:]); err != nil || *db == "" {
		return usage
	}
	switch {
	case args[0] == "serve" && *socket != "":
		return serve(*db, *socket)
	case args[0] == "check":
		s, err := openStore(*db, true)
		if err != nil {
			return err
		}
		defer s.db.Close()
		rows, err := s.check()
		if err != nil {
			return err
		}
		fmt.Printf("ok %d rows\n", rows)
		return nil
	}
	return usage
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		log.Fatal(err)
	}
}

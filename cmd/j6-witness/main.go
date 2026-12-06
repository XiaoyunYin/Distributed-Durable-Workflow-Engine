package main

import (
	"context"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"durable-agent-execution-engine/internal/j6witness"
	"github.com/segmentio/kafka-go"
)

type config struct {
	Address           string `json:"address"`
	Arm               string `json:"arm"`
	Namespace         string `json:"namespace"`
	Journal           string `json:"journal"`
	DSNFile           string `json:"dsn_file"`
	PermitTokenFile   string `json:"permit_token_file"`
	ObserverTokenFile string `json:"observer_token_file"`
	KafkaAddress      string `json:"kafka_address"`
	KafkaUserFile     string `json:"kafka_user_file"`
	KafkaPasswordFile string `json:"kafka_password_file"`
	KafkaCAFile       string `json:"kafka_ca_file"`
	OffsetGroup       string `json:"offset_group"`
	KubeURL           string `json:"kube_url"`
	KubeCAFile        string `json:"kube_ca_file"`
	KubeTokenFile     string `json:"kube_token_file"`
	PodSelector       string `json:"pod_selector"`
	Container         string `json:"container"`
	DirectProbePort   int    `json:"direct_probe_port"`
	NodeURL           string `json:"node_url"`
	NodeTokenFile     string `json:"node_token_file"`
	NodeCAFile        string `json:"node_ca_file"`
}

type journal struct {
	sync.Mutex
	file *os.File
}

func (j *journal) append(kind string, record any) error {
	return j.write(kind, record, true)
}

// write encodes one row before taking the lock, appends it and, with sync,
// flushes the file. A diagnostic row is not synced; the next synced row flushes it.
func (j *journal) write(kind string, record any, sync bool) error {
	row, err := json.Marshal(struct {
		Kind string `json:"kind"`
		Data any    `json:"data"`
	}{kind, record})
	if err != nil {
		return err
	}
	j.Lock()
	defer j.Unlock()
	if _, err := j.file.Write(append(row, '\n')); err != nil {
		return err
	}
	if !sync {
		return nil
	}
	return j.file.Sync()
}

// refused logs and journals one bounded, redacted permit refusal (Amendment 3).
// It runs on the authority's background writer, never on the request path, and
// does not sync the journal: a refusal is a diagnostic. A journal error is
// logged and changes no permit response.
func refused(j *journal, r j6witness.Refusal) {
	log.Printf("J6 witness permit refused sequence=%d stage=%s status=%d delivery=%s dropped=%d reason=%q",
		r.Sequence, r.Stage, r.Status, r.DeliveryID, r.Dropped, r.Reason)
	if r.Sequence == j6witness.MaxRefusals {
		log.Printf("J6 witness permit refusals reached %d; later refusals are not reported", j6witness.MaxRefusals)
	}
	if err := j.write("refusal", r, false); err != nil {
		log.Printf("J6 witness refusal journal failed: %v", err)
	}
}

func secret(path string) (string, error) {
	value, err := os.ReadFile(path)
	if err != nil || strings.TrimSpace(string(value)) == "" {
		return "", errors.New("missing witness credential input")
	}
	return strings.TrimSpace(string(value)), nil
}

func tlsConfig(caFile string) (*tls.Config, error) {
	ca, err := os.ReadFile(caFile)
	roots := x509.NewCertPool()
	if err != nil || !roots.AppendCertsFromPEM(ca) {
		return nil, errors.New("missing read-only observer CA")
	}
	return &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}, nil
}

func client(caFile string) (*http.Client, error) {
	tls, err := tlsConfig(caFile)
	if err != nil {
		return nil, err
	}
	return &http.Client{Transport: &http.Transport{TLSClientConfig: tls}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}, nil
}

func run(ctx context.Context, c config) error {
	if c.Address == "" || c.Namespace == "" || c.PodSelector == "" || c.Container == "" ||
		(c.Arm != "pg" && c.Arm != "kafka") || c.KafkaAddress == "" || !strings.HasPrefix(c.OffsetGroup, "j6-") ||
		(c.Arm == "pg" && (c.DirectProbePort < 1 || c.DirectProbePort > 65535)) ||
		c.OffsetGroup == "j6-" || !strings.HasPrefix(c.KubeURL, "https://") || !strings.HasPrefix(c.NodeURL, "https://") {
		return errors.New("incomplete J6 witness configuration")
	}
	dsn, err := secret(c.DSNFile)
	if err != nil {
		return err
	}
	permit, err := secret(c.PermitTokenFile)
	if err != nil {
		return err
	}
	observer, err := secret(c.ObserverTokenFile)
	if err != nil {
		return err
	}
	kube, err := secret(c.KubeTokenFile)
	if err != nil {
		return err
	}
	node, err := secret(c.NodeTokenFile)
	if err != nil {
		return err
	}
	if permit == observer {
		return errors.New("witness permit and observation credentials must differ")
	}
	kubeClient, err := client(c.KubeCAFile)
	if err != nil {
		return err
	}
	nodeClient, err := client(c.NodeCAFile)
	if err != nil {
		return err
	}
	pods := j6witness.Pods{Client: kubeClient, Endpoint: strings.TrimRight(c.KubeURL, "/"), Token: kube, Namespace: c.Namespace,
		Selector: c.PodSelector, Container: c.Container, NodeEndpoint: c.NodeURL, NodeToken: node, NodeClient: nodeClient}
	// The transport only reads local files and builds the client: an error here is
	// a configuration error, so it is fatal and not retried.
	transport, err := readOnlyKafkaTransport(c)
	if err != nil {
		return err
	}
	defer transport.CloseIdleConnections()
	broker := j6witness.Kafka{Client: &kafka.Client{Addr: kafka.TCP(c.KafkaAddress), Transport: transport}, Group: c.OffsetGroup, Fresh: true}
	// A transient failure of the database or of the first cut (a grant, an ACL or
	// a listener that is not ready yet) is retried until one startup deadline,
	// each attempt logged. The journal below is created only after the cut exists.
	secrets := startupSecrets(dsn, permit, observer, kube, node)
	db, initial, err := bootstrap(newStartup(ctx, defaultStartupPolicy(secrets)), bootstrapOps{
		open: func(attempt context.Context) (*j6witness.Postgres, error) {
			return j6witness.OpenPostgres(attempt, dsn, c.Namespace)
		},
		capture: func(attempt context.Context, db *j6witness.Postgres) (j6witness.RestartCut, error) {
			return j6witness.CaptureCut(attempt, "initial", db, broker, true)
		},
	})
	if err != nil {
		return err
	}
	defer db.Pool.Close()
	file, err := os.OpenFile(c.Journal, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	defer file.Close()
	j := &journal{file: file}
	if err := j.append("cut", initial); err != nil {
		return err
	}
	dir, err := os.Open(filepath.Dir(c.Journal))
	if err != nil {
		return err
	}
	err = dir.Sync()
	_ = dir.Close()
	if err != nil {
		return err
	}
	authority := &j6witness.Authority{Arm: c.Arm, Token: permit, LocateWorker: pods.Worker, ReadKafka: broker.Delivery, ReadState: db.Delivery,
		Journal: func(record j6witness.PermitRecord) error { return j.append("permit", record) },
		Redact:  func(text string) string { return redactText(text, secrets) },
		Refused: func(r j6witness.Refusal) { refused(j, r) }}
	mux := http.NewServeMux()
	mux.Handle(j6witness.PermitPath, authority)
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.NotFound(w, r)
			return
		}
		if subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+observer)) != 1 {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		read, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()
		lower, err := db.Clock(read)
		var value any
		kind := ""
		if err == nil {
			switch r.URL.Path {
			case "/v1/j6/cut":
				kind = "cut"
				cut := r.URL.Query().Get("label")
				switch cut {
				case "restart", "restart-live", "terminal", "deadline", "warmup":
					value, err = j6witness.CaptureCut(read, cut, db, broker, cut == "restart")
				default:
					err = errors.New("unregistered cut label")
				}
			case "/v1/j6/snapshot":
				kind = "snapshot"
				value, err = db.Snapshot(read)
			case "/v1/j6/claims":
				kind = "claims"
				value, err = db.Claims(read)
			case "/v1/j6/positions":
				kind = "positions"
				value, err = broker.Positions(read)
			case "/v1/j6/pods":
				kind = "pods"
				value, err = pods.List(read)
			case "/v1/j6/termination":
				kind = "termination"
				value, err = pods.Termination(read, r.URL.Query().Get("pod_uid"), r.URL.Query().Get("container_id"))
			case "/v1/j6/probe":
				kind = "probe"
				lane, parseErr := strconv.Atoi(r.URL.Query().Get("lane"))
				if c.Arm != "pg" || parseErr != nil || lane < 0 || lane > 7 {
					err = errors.New("invalid direct probe lane")
				} else {
					value, err = pods.DirectProbe(read, lane, c.DirectProbePort, permit)
				}
			case "/v1/j6/clock":
				kind = "clock"
				value = lower
			default:
				http.NotFound(w, r)
				return
			}
		}
		if err == nil {
			var upper time.Time
			upper, err = db.Clock(read)
			if err == nil {
				row := struct {
					Lower time.Time `json:"db_lower"`
					Upper time.Time `json:"db_upper"`
					Value any       `json:"value"`
				}{lower, upper, value}
				err = j.append(kind, row)
				if err == nil {
					w.Header().Set("Content-Type", "application/json")
					_ = json.NewEncoder(w).Encode(row)
					return
				}
			}
		}
		log.Printf("J6 witness observation %s failed: %v", kind, err)
		http.Error(w, "observation unavailable", http.StatusConflict)
	})
	server := &http.Server{Addr: c.Address, Handler: mux, ReadHeaderTimeout: time.Second, ReadTimeout: time.Second, WriteTimeout: 7 * time.Second, IdleTimeout: 10 * time.Second}
	done := make(chan error, 1)
	go func() { done <- server.ListenAndServe() }()
	defer func() {
		if dropped := authority.Close(); dropped > 0 {
			log.Printf("J6 witness dropped %d permit refusal reports at a full queue", dropped)
		}
	}()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 8*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdown); err != nil {
			return err
		}
		if err := <-done; !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	}
}

func main() {
	path := flag.String("config", "", "path to the J6 witness JSON config")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	raw, err := os.ReadFile(*path)
	if err == nil {
		var c config
		if err = json.Unmarshal(raw, &c); err == nil {
			err = run(ctx, c)
		}
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

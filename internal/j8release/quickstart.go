package j8release

import (
	"bytes"
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"durable-agent-execution-engine/internal/j8contract"
	"durable-agent-execution-engine/internal/state"
	"github.com/jackc/pgx/v5"
)

const FixtureLabel = "Compose-only TokenReview fixture"
const QuickDefinition = "j8-quickstart"
const TenantIssuer = "https://j8-fixture.invalid"
const TenantAudience = "durable-j8-api"
const ReviewIssuer = "https://compose-tokenreview-fixture.invalid"
const ReviewAudience = "j8-fixture-worker"
const ReviewSubject = "system:serviceaccount:j8-quickstart:fixture-worker"
const reviewDNS = "tokenreview-fixture"
const reviewPath = "/apis/authentication.k8s.io/v1/tokenreviews"

func FixtureFiles(directory string) error {
	if err := os.Mkdir(directory, 0700); err != nil {
		return err
	}
	tenant, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return err
	}
	worker, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return err
	}
	tlsKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return err
	}
	now := time.Now()
	jwks, _ := json.Marshal(map[string]any{"keys": []map[string]string{{
		"kid": "fixture", "kty": "RSA", "alg": "RS256", "use": "sig", "e": "AQAB", "n": base64.RawURLEncoding.EncodeToString(tenant.N.Bytes()),
	}}})
	template := &x509.Certificate{
		SerialNumber: big.NewInt(now.UnixNano()), Subject: pkix.Name{CommonName: FixtureLabel}, DNSNames: []string{reviewDNS},
		NotBefore: now.Add(-time.Minute), NotAfter: now.Add(2 * time.Hour), IsCA: true, BasicConstraintsValid: true,
		KeyUsage:    x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment | x509.KeyUsageCertSign,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	cert, err := x509.CreateCertificate(rand.Reader, template, template, &tlsKey.PublicKey, tlsKey)
	if err != nil {
		return err
	}
	reviewer := make([]byte, 32)
	if _, err := rand.Read(reviewer); err != nil {
		return err
	}
	workerPublic, err := x509.MarshalPKIXPublicKey(&worker.PublicKey)
	if err != nil {
		return err
	}
	tenantClaims := map[string]any{"iss": TenantIssuer, "aud": TenantAudience, "sub": "requester", "namespace": QuickDefinition, "exp": now.Add(30 * time.Minute).Unix()}
	token, err := fixtureToken(tenant, tenantClaims)
	if err != nil {
		return err
	}
	files := map[string][]byte{
		"jwks.json": jwks, "tenant.token": []byte(token),
		"reviewer.token": []byte(base64.RawURLEncoding.EncodeToString(reviewer)),
		"worker.pem":     pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: workerPublic}),
		"tls.pem":        pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert}),
		"tls-key.pem":    pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(tlsKey)}),
	}
	for _, pod := range []string{"worker-a", "worker-b"} {
		caller, err := fixtureToken(worker, map[string]any{"iss": ReviewIssuer, "aud": []string{ReviewAudience}, "sub": ReviewSubject,
			"exp": now.Add(30 * time.Minute).Unix(), "pod": pod, "uid": "compose-fixture-" + pod})
		if err != nil {
			return err
		}
		files[pod+".token"] = []byte(caller)
	}
	for name, body := range files {
		// The enclosing directory is private on the host. Each container sees
		// only its explicitly mounted files and runs as the release non-root UID.
		if err := os.WriteFile(filepath.Join(directory, name), body, 0444); err != nil {
			return err
		}
	}
	return nil
}

func fixtureToken(key *rsa.PrivateKey, claims map[string]any) (string, error) {
	header := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"RS256","kid":"fixture","typ":"JWT"}`))
	payload, err := json.Marshal(claims)
	if err != nil {
		return "", err
	}
	wire := header + "." + base64.RawURLEncoding.EncodeToString(payload)
	sum := sha256.Sum256([]byte(wire))
	signature, err := rsa.SignPKCS1v15(rand.Reader, key, crypto.SHA256, sum[:])
	if err != nil {
		return "", err
	}
	return wire + "." + base64.RawURLEncoding.EncodeToString(signature), nil
}

type Review struct {
	Public   *rsa.PublicKey
	Reviewer string
}
type reviewClaims struct {
	Iss, Sub, Pod, UID string
	Aud                []string
	Exp                int64
}

func ParseReviewKey(raw []byte) (*rsa.PublicKey, error) {
	block, rest := pem.Decode(raw)
	if block == nil || len(bytes.TrimSpace(rest)) != 0 {
		return nil, errors.New("invalid fixture public key")
	}
	key, err := x509.ParsePKIXPublicKey(block.Bytes)
	if err != nil {
		return nil, err
	}
	public, ok := key.(*rsa.PublicKey)
	if !ok || public.Size() != 256 {
		return nil, errors.New("expected fixture RSA-2048 key")
	}
	return public, nil
}

func (v Review) verify(token string) (reviewClaims, bool) {
	var c reviewClaims
	p := strings.Split(token, ".")
	if len(p) != 3 || len(token) > 16<<10 || v.Public == nil {
		return c, false
	}
	header, err := base64.RawURLEncoding.DecodeString(p[0])
	if err != nil || string(header) != `{"alg":"RS256","kid":"fixture","typ":"JWT"}` {
		return c, false
	}
	body, err := base64.RawURLEncoding.DecodeString(p[1])
	if err != nil || json.Unmarshal(body, &c) != nil {
		return c, false
	}
	sig, err := base64.RawURLEncoding.DecodeString(p[2])
	sum := sha256.Sum256([]byte(p[0] + "." + p[1]))
	valid := err == nil && rsa.VerifyPKCS1v15(v.Public, crypto.SHA256, sum[:], sig) == nil &&
		c.Iss == ReviewIssuer && c.Sub == ReviewSubject && slices.Equal(c.Aud, []string{ReviewAudience}) &&
		c.Exp > time.Now().Unix() && (c.Pod == "worker-a" || c.Pod == "worker-b") && c.UID == "compose-fixture-"+c.Pod
	return c, valid
}

func (v Review) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/healthz" && r.Method == "GET" {
		w.WriteHeader(200)
		return
	}
	if r.URL.Path != reviewPath || r.Method != "POST" {
		http.NotFound(w, r)
		return
	}
	if v.Reviewer == "" || subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+v.Reviewer)) != 1 {
		w.WriteHeader(401)
		return
	}
	var request struct {
		APIVersion, Kind string
		Spec             struct {
			Token     string
			Audiences []string
		}
	}
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 32<<10))
	if decoder.Decode(&request) != nil || decoder.Decode(new(any)) != io.EOF ||
		request.APIVersion != "authentication.k8s.io/v1" || request.Kind != "TokenReview" ||
		!slices.Equal(request.Spec.Audiences, []string{ReviewAudience}) {
		w.WriteHeader(400)
		return
	}
	c, ok := v.verify(request.Spec.Token)
	status := map[string]any{"authenticated": ok}
	if ok {
		status["audiences"] = []string{ReviewAudience}
		status["user"] = map[string]any{"username": c.Sub, "extra": map[string][]string{
			"authentication.kubernetes.io/pod-name": {c.Pod}, "authentication.kubernetes.io/pod-uid": {c.UID},
		}}
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(201)
	_ = json.NewEncoder(w).Encode(map[string]any{"apiVersion": "authentication.k8s.io/v1", "kind": "TokenReview", "status": status})
}

func Seed(ctx context.Context, db string) error {
	store, err := state.NewFromURL(ctx, db)
	if err != nil {
		return errors.New("open definition seed database")
	}
	defer store.Close()
	return store.CreateDefinition(ctx, state.DefinitionInput{DefinitionID: QuickDefinition, Version: 1, DefinitionHash: QuickDefinition,
		Graph:            []byte(`{"entry":"pure.add","nodes":[{"id":"pure.add","kind":"activity","next":"pure.echo"},{"id":"pure.echo","kind":"activity","next":"done"},{"id":"done","kind":"success"}]}`),
		ActivityVersions: []byte(`{"pure.add":"v1","pure.echo":"v1"}`), EffectClasses: []byte(`{"pure.add":"PURE_ACTIVITY","pure.echo":"PURE_ACTIVITY"}`)})
}

func QuickHTTP(ctx context.Context, base, token, id string) (int64, error) {
	response, err := j8contract.Call(ctx, base, token, "POST", "/v1/workflows", j8contract.Submit(id, QuickDefinition, QuickDefinition, "pure.add", []int{1, 2, 3}))
	if err != nil {
		return 0, err
	}
	wf, _ := response.JSON["workflow"].(map[string]any)
	if response.Status != 201 || response.JSON["created"] != true || wf["workflow_id"] != id {
		return 0, errors.New("quickstart submission did not bind to ID")
	}
	for {
		status, err := j8contract.Call(ctx, base, token, "GET", "/v1/workflows/"+id, nil)
		if err != nil {
			return 0, err
		}
		wf, _ := status.JSON["workflow"].(map[string]any)
		if status.Status != 200 || wf["workflow_id"] != id {
			return 0, errors.New("quickstart status mismatch")
		}
		switch wf["state"] {
		case "SUCCEEDED":
			rev, _ := wf["revision"].(float64)
			if rev <= 0 {
				return 0, errors.New("terminal revision missing")
			}
			return int64(rev), nil
		case "FAILED", "REJECTED", "CANCELED", "ABANDONED", "RECONCILIATION_REQUIRED":
			return 0, fmt.Errorf("terminal state %s", wf["state"])
		}
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-time.After(200 * time.Millisecond):
		}
	}
}

type Witness struct {
	WorkflowID, State, Result, Requester   string
	Revision                               int64
	Workflows, SuccessfulReceipts, Effects int
	Nodes                                  []string
}

func QuickWitness(ctx context.Context, connect, id string) (Witness, error) {
	w := Witness{WorkflowID: id}
	db, err := pgx.Connect(ctx, connect)
	if err != nil {
		return w, errors.New("connect independent result witness")
	}
	defer db.Close(ctx)
	tx, err := db.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly, IsoLevel: pgx.RepeatableRead})
	if err != nil {
		return w, err
	}
	defer tx.Rollback(ctx)
	err = tx.QueryRow(ctx, `SELECT w.state,w.revision,n.accepted_result::text,r.subject,
		(SELECT count(*) FROM engine.workflow_executions),
		(SELECT count(*) FROM engine.activity_attempts a WHERE a.workflow_id=w.workflow_id AND a.state='SUCCEEDED' AND a.result IS NOT NULL
		 AND a.worker_id LIKE 'system:serviceaccount:j8-quickstart:fixture-worker:pod:worker-%'),
		(SELECT array_agg(a.node_id ORDER BY a.node_id) FROM engine.activity_attempts a
		 WHERE a.workflow_id=w.workflow_id AND a.state='SUCCEEDED'),
		(SELECT count(*) FROM engine.effect_records)+(SELECT count(*) FROM engine.effect_call_attempts)+
		(SELECT count(*) FROM effects.effect_records)+(SELECT count(*) FROM effects.effect_call_attempts)
		FROM engine.workflow_executions w
		JOIN engine.node_instances n ON n.workflow_id=w.workflow_id AND n.node_id='pure.echo' AND n.iteration=0
		JOIN engine.j12_workflow_requesters r ON r.workflow_id=w.workflow_id
		WHERE w.workflow_id=$1 AND w.namespace='j8-quickstart' AND w.submission_key=$1 AND r.issuer=$2`, id, TenantIssuer).
		Scan(&w.State, &w.Revision, &w.Result, &w.Requester, &w.Workflows, &w.SuccessfulReceipts, &w.Nodes, &w.Effects)
	if err != nil {
		return w, err
	}
	if w.State != "SUCCEEDED" || w.Result != "6" || w.Requester != "requester" || w.Workflows != 1 ||
		w.SuccessfulReceipts != 2 || !slices.Equal(w.Nodes, []string{"pure.add", "pure.echo"}) || w.Effects != 0 {
		return w, fmt.Errorf("unexpected durable quickstart result %+v", w)
	}
	return w, tx.Commit(ctx)
}

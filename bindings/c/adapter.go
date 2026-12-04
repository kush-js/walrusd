package c

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/url"
	"strings"
	"time"

	"walrusd/lease"
	"walrusd/litestream"
	"walrusd/runtime"
	"walrusd/walrusderr"
)

// Adapter adapts the Go runtime.Runtime to the byte-envelope ABI.
type Adapter struct {
	rt                 *runtime.Runtime
	maxReadResultBytes int64
}

// NewAdapter builds an Adapter over a lease-store-backed runtime.
func NewAdapter(store lease.Store, owner string, cfg runtime.Config) (*Adapter, error) {
	rt, err := runtime.New(store, owner, cfg)
	if err != nil {
		return nil, err
	}
	return &Adapter{rt: rt, maxReadResultBytes: cfg.MaxReadResultBytes}, nil
}

// ReadDSNRequest asks for a natively-openable read DSN for a descriptor.
type ReadDSNRequest struct {
	Descriptor descriptorJSON `json:"descriptor"`
}

// ReadDSNResult carries the DSN, the VFS name it uses, and the replica URL
// for the loadable-extension native read path.
type ReadDSNResult struct {
	DSN        string `json:"dsn"`
	VFS        string `json:"vfs"`
	ReplicaURL string `json:"replica_url,omitempty"`
}

// WriteRequest is one batched mutation (spec §11: batch-oriented so one
// SQLite connection and one lease cover the whole operation).
type WriteRequest struct {
	Descriptor     descriptorJSON `json:"descriptor"`
	IdempotencyKey string         `json:"idempotency_key"`
	Statements     []statement    `json:"statements"`
}

// ReadRequest is one batched read.
type ReadRequest struct {
	Descriptor  descriptorJSON `json:"descriptor"`
	SQL         string         `json:"sql"`
	Params      []any          `json:"params,omitempty"`
	Consistency string         `json:"consistency,omitempty"` // remote_committed (default)
	MinTXID     string         `json:"min_txid,omitempty"`
}

type descriptorJSON struct {
	DatabaseID  string      `json:"database_id"`
	Storage     profileJSON `json:"storage"`
	Credentials credsJSON   `json:"credentials"`
}

type profileJSON struct {
	Provider        string `json:"provider"`
	Endpoint        string `json:"endpoint,omitempty"`
	Region          string `json:"region,omitempty"`
	Bucket          string `json:"bucket,omitempty"`
	RootPrefix      string `json:"root_prefix,omitempty"`
	AccessKeyID     string `json:"access_key_id,omitempty"`
	SecretAccessKey string `json:"secret_access_key,omitempty"`
	FileRoot        string `json:"file_root,omitempty"`
}

type credsJSON struct {
	AccessKeyID     string `json:"access_key_id,omitempty"`
	SecretAccessKey string `json:"secret_access_key,omitempty"`
}

type statement struct {
	SQL    string `json:"sql"`
	Params []any  `json:"params,omitempty"`
}

// WriteResult returns the flushed remote TXID for read-after-write (spec §9).
type WriteResult struct {
	TXID string `json:"txid,omitempty"`
}

// ReadResult returns rows as columnar JSON.
type ReadResult struct {
	Columns []string          `json:"columns"`
	Rows    []json.RawMessage `json:"rows"`
}

func (a *Adapter) WithWriteBytes(ctx handledCtx, req []byte) ([]byte, error) {
	var r WriteRequest
	if err := decodeRequest(req, &r); err != nil {
		return nil, walrusderr.Wrap(walrusderr.ClassInvalidArgument, "decode write request", err)
	}
	cctx, cancel := ctx.context()
	defer cancel()

	d := ddescriptor(r.Descriptor)
	res, err := a.rt.WithWriteContext(cctx, d, r.IdempotencyKey, func(ctx context.Context, conn *sql.Conn) error {
		for i, st := range r.Statements {
			if _, err := conn.ExecContext(ctx, st.SQL, bindParams(st.Params)...); err != nil {
				sum := sha256.Sum256([]byte(st.SQL))
				return fmt.Errorf("statement %d (sql sha256:%x): %w", i, sum[:8], err)
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return json.Marshal(WriteResult{TXID: res.TXID})
}

func (a *Adapter) WithReadBytes(ctx handledCtx, req []byte) ([]byte, error) {
	var r ReadRequest
	if err := decodeRequest(req, &r); err != nil {
		return nil, walrusderr.Wrap(walrusderr.ClassInvalidArgument, "decode read request", err)
	}
	cctx, cancel := ctx.context()
	defer cancel()

	d := ddescriptor(r.Descriptor)
	var res ReadResult
	err := a.rt.WithReadAt(cctx, d, r.MinTXID, func(ctx context.Context, conn *sql.Conn) error {
		rows, err := conn.QueryContext(ctx, r.SQL, bindParams(r.Params)...)
		if err != nil {
			return err
		}
		defer rows.Close()
		cols, err := rows.Columns()
		if err != nil {
			return err
		}
		res.Columns = cols
		if !rows.Next() {
			return rows.Err()
		}

		keys := uniqueColumnKeys(cols)
		vals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		row := make(map[string]any, len(cols))
		var total int
		for {
			if err := rows.Scan(ptrs...); err != nil {
				return err
			}
			for i := range cols {
				row[keys[i]] = normalize(vals[i])
			}
			b, err := json.Marshal(row)
			if err != nil {
				return err
			}
			// A runaway query must not OOM the process: the write path has
			// MaxTempWriteBuffer, the read path has this cap.
			total += len(b)
			if a.maxReadResultBytes > 0 && int64(total) > a.maxReadResultBytes {
				return walrusderr.New(walrusderr.ClassInvalidArgument,
					fmt.Sprintf("read result exceeds %d bytes", a.maxReadResultBytes))
			}
			res.Rows = append(res.Rows, b)
			if !rows.Next() {
				return rows.Err()
			}
		}
	})
	if err != nil {
		return nil, err
	}
	return json.Marshal(res)
}

// Close releases runtime resources.
func (a *Adapter) Close() error { return a.rt.Close() }

// ReadDSNBytes registers the per-database read VFS and returns both the DSN
// the host's own SQLite can open (e.g. node:sqlite) and the litestream replica
// URL for attaching the loadable VFS extension in a separate host process.
func (a *Adapter) ReadDSNBytes(ctx handledCtx, req []byte) ([]byte, error) {
	var r ReadDSNRequest
	if err := json.Unmarshal(req, &r); err != nil {
		return nil, walrusderr.Wrap(walrusderr.ClassInvalidArgument, "decode read_dsn request", err)
	}
	cctx, cancel := ctx.context()
	defer cancel()
	d := ddescriptor(r.Descriptor)
	dbID, err := d.Identity()
	if err != nil {
		return nil, walrusderr.Wrap(walrusderr.ClassInvalidArgument, "database id", err)
	}
	dsn, err := a.rt.ReadDSN(cctx, d)
	if err != nil {
		return nil, err
	}
	// The VFS name is embedded in the DSN after "vfs=".
	vfs := ""
	if i := strings.Index(dsn, "vfs="); i >= 0 {
		vfs = dsn[i+4:]
		if j := strings.IndexByte(vfs, '&'); j >= 0 {
			vfs = vfs[:j]
		}
	}
	// Replica URL for the loadable-extension path (bun native reads): the
	// litestream s3 URL at this database's replica prefix.
	p := d.Storage
	replicaURL := ""
	if p.Provider == "s3" && p.Bucket != "" {
		prefix := dbID.ReplicaPrefix(p.RootPrefix)
		u := "s3://" + p.Bucket + "/" + prefix
		q := []string{}
		if p.Endpoint != "" {
			q = append(q, "endpoint="+url.QueryEscape(p.Endpoint))
		}
		if p.Region != "" {
			q = append(q, "region="+url.QueryEscape(p.Region))
		}
		if len(q) > 0 {
			u += "?" + strings.Join(q, "&")
		}
		replicaURL = u
	}
	return json.Marshal(ReadDSNResult{DSN: dsn, VFS: vfs, ReplicaURL: replicaURL})
}

func ddescriptor(d descriptorJSON) runtime.DatabaseDescriptor {
	return runtime.DatabaseDescriptor{
		DatabaseID: d.DatabaseID,
		Storage:    runtimeProfile(d.Storage),
		Credentials: runtime.StaticCredentials{
			AccessKeyID:     d.Credentials.AccessKeyID,
			SecretAccessKey: d.Credentials.SecretAccessKey,
		},
	}
}

func runtimeProfile(p profileJSON) litestream.Profile {
	return litestream.Profile{
		Provider:        p.Provider,
		Endpoint:        p.Endpoint,
		Region:          p.Region,
		Bucket:          p.Bucket,
		RootPrefix:      p.RootPrefix,
		AccessKeyID:     p.AccessKeyID,
		SecretAccessKey: p.SecretAccessKey,
		FileRoot:        p.FileRoot,
	}
}

func (c handledCtx) context() (context.Context, context.CancelFunc) {
	if c.DeadlineMs > 0 {
		return context.WithDeadline(context.Background(), time.UnixMilli(c.DeadlineMs))
	}
	return context.WithCancel(context.Background())
}

// decodeRequest decodes an envelope payload keeping JSON number literals
// exact (json.Number) so 64-bit integers survive the round trip.
func decodeRequest(req []byte, v any) error {
	dec := json.NewDecoder(bytes.NewReader(req))
	dec.UseNumber()
	return dec.Decode(v)
}

// bindParams converts JSON values to SQLite-native binds. Integral number
// literals bind as int64: the JSON default of float64 silently rounds
// integers above 2^53. Non-integral literals bind as float64. A { "$blob":
// "<base64>" } object binds as a BLOB byte slice.
func bindParams(params []any) []any {
	out := make([]any, len(params))
	for i, p := range params {
		if n, ok := p.(json.Number); ok {
			if iv, err := n.Int64(); err == nil {
				out[i] = iv
			} else if fv, err := n.Float64(); err == nil {
				out[i] = fv
			} else {
				out[i] = n.String()
			}
			continue
		}
		if m, ok := p.(map[string]any); ok {
			if b, ok := m["$blob"].(string); ok {
				if raw, err := base64.StdEncoding.DecodeString(b); err == nil {
					out[i] = raw
					continue
				}
			}
		}
		out[i] = p
	}
	return out
}

// uniqueColumnKeys disambiguates duplicate column names so `SELECT a.id,
// b.id` keeps both values instead of silently collapsing them. The first
// occurrence keeps its name; later ones get a _2, _3, ... suffix.
func uniqueColumnKeys(cols []string) []string {
	seen := make(map[string]int, len(cols))
	keys := make([]string, len(cols))
	for i, c := range cols {
		n := seen[c]
		seen[c] = n + 1
		if n == 0 {
			keys[i] = c
			continue
		}
		keys[i] = fmt.Sprintf("%s_%d", c, n+1)
	}
	return keys
}

// normalize converts driver values into JSON-safe equivalents. BLOBs are
// base64: a JSON string cannot carry raw bytes without corrupting non-UTF-8
// content.
func normalize(v any) any {
	switch t := v.(type) {
	case []byte:
		return base64.StdEncoding.EncodeToString(t)
	default:
		return v
	}
}

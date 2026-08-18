package main

import (
	"fmt"

	"github.com/benbjohnson/litestream"
	"github.com/benbjohnson/litestream/file"
	"github.com/benbjohnson/litestream/httpfeed"
	"github.com/benbjohnson/litestream/httpreplica"
)

// AuthConfig is the required, explicit authentication acknowledgment for
// HTTP feeds and HTTP replicas. There is no default; "none" must be chosen
// deliberately — the transport is the entire security boundary.
type AuthConfig struct {
	Type string `yaml:"type"`
}

// validateAuthConfig requires an explicit auth block with type "none".
func validateAuthConfig(a *AuthConfig, what string) error {
	if a == nil {
		return fmt.Errorf("%s requires an explicit auth block (type: none)", what)
	}
	if a.Type != "none" {
		return fmt.Errorf("%s: unsupported auth type %q; the only supported auth type is \"none\"", what, a.Type)
	}
	return nil
}

// FeedServerConfig configures the read-only HTTP LTX feed server that runs
// inside `litestream replicate`.
type FeedServerConfig struct {
	Addr            string             `yaml:"addr"`
	AllowPublicBind bool               `yaml:"allow-public-bind"`
	Feeds           []*FeedEntryConfig `yaml:"feeds"`
}

// FeedEntryConfig exposes one configured database's file replica as a feed.
type FeedEntryConfig struct {
	Name   string      `yaml:"name"`
	DB     string      `yaml:"db"`
	FeedID string      `yaml:"feed-id"` // optional; defaults to the absolute source database path
	Auth   *AuthConfig `yaml:"auth"`
}

// newHTTPReplicaClientFromConfig returns an HTTP read replica client built
// from a replica config.
func newHTTPReplicaClientFromConfig(c *ReplicaConfig) (*httpreplica.ReplicaClient, error) {
	if c.URL == "" {
		return nil, fmt.Errorf("http replica requires a url")
	}
	if c.Path != "" {
		return nil, fmt.Errorf("cannot specify path for http replica")
	}
	if err := validateAuthConfig(c.Auth, "http replica"); err != nil {
		return nil, err
	}

	cfg := httpreplica.Config{
		URL:    c.URL,
		FeedID: c.FeedID,
		Auth:   c.Auth.Type,
		Notify: c.Notify,
	}
	if c.PollInterval != nil {
		cfg.PollInterval = *c.PollInterval
	}
	return httpreplica.NewReplicaClient(cfg)
}

// newFeedServerFromConfig resolves feed entries against the opened store and
// builds the feed server. Every feed must reference a configured database
// whose replica is a file replica; the server serves that replica read-only.
// A feed without an explicit feed-id uses the expanded absolute source
// database path as its effective identity.
func newFeedServerFromConfig(cfg *FeedServerConfig, store *litestream.Store) (*httpfeed.Server, error) {
	sc := httpfeed.Config{
		Addr:            cfg.Addr,
		AllowPublicBind: cfg.AllowPublicBind,
	}

	if len(cfg.Feeds) == 0 {
		return nil, fmt.Errorf("feed server requires at least one feed")
	}
	for _, entry := range cfg.Feeds {
		if err := validateAuthConfig(entry.Auth, fmt.Sprintf("feed %q", entry.Name)); err != nil {
			return nil, err
		}
		dbPath, err := expand(entry.DB)
		if err != nil {
			return nil, err
		}

		var replicaPath string
		for _, db := range store.DBs() {
			if db.Path() != dbPath {
				continue
			}
			if db.Replica == nil || db.Replica.Client == nil {
				return nil, fmt.Errorf("feed %q: database %s has no replica", entry.Name, entry.DB)
			}
			fc, ok := db.Replica.Client.(*file.ReplicaClient)
			if !ok {
				return nil, fmt.Errorf("feed %q: database %s must use a file replica, has %q", entry.Name, entry.DB, db.Replica.Client.Type())
			}
			replicaPath = fc.Path()
		}
		if replicaPath == "" {
			return nil, fmt.Errorf("feed %q: database not found in config: %s", entry.Name, entry.DB)
		}

		feedID := entry.FeedID
		if feedID == "" {
			feedID = dbPath
		}

		sc.Feeds = append(sc.Feeds, httpfeed.FeedConfig{
			Name:        entry.Name,
			ReplicaPath: replicaPath,
			FeedID:      feedID,
		})
	}

	return httpfeed.NewServer(sc)
}

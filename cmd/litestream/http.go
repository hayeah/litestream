package main

import (
	"fmt"
	"time"

	"github.com/benbjohnson/litestream"
	"github.com/benbjohnson/litestream/file"
	"github.com/benbjohnson/litestream/httpauth"
	"github.com/benbjohnson/litestream/httpfeed"
	"github.com/benbjohnson/litestream/httpreplica"
)

// AuthConfig selects the application-layer authentication for HTTP feeds and
// HTTP replicas. Wherever it appears it is required; there is no default
// mode. "none" must be chosen explicitly.
type AuthConfig struct {
	Type             string `yaml:"type"`
	Token            string `yaml:"token"`              // client side, bearer mode
	TokenDigestsPath string `yaml:"token-digests-path"` // server side, bearer mode
}

// FeedServerConfig configures the read-only HTTP LTX feed server that runs
// inside `litestream replicate`.
type FeedServerConfig struct {
	Addr            string             `yaml:"addr"`
	AllowPublicBind bool               `yaml:"allow-public-bind"`
	MaxEventConns   *int               `yaml:"max-event-connections"`
	HeartbeatEvery  *time.Duration     `yaml:"heartbeat-interval"`
	MaxListEntries  *int               `yaml:"max-list-entries"`
	Feeds           []*FeedEntryConfig `yaml:"feeds"`
}

// FeedEntryConfig exposes one configured database's file replica as a feed.
type FeedEntryConfig struct {
	Name string      `yaml:"name"`
	DB   string      `yaml:"db"`
	Auth *AuthConfig `yaml:"auth"`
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
	if c.Auth == nil {
		return nil, fmt.Errorf("http replica requires an explicit auth block (type: none or type: bearer)")
	}

	cfg := httpreplica.Config{
		URL:         c.URL,
		AuthMode:    httpauth.Mode(c.Auth.Type),
		BearerToken: c.Auth.Token,
		EventStream: c.EventStream,
	}
	if c.PollInterval != nil {
		cfg.PollInterval = *c.PollInterval
	}
	return httpreplica.NewReplicaClient(cfg)
}

// newFeedServerFromConfig resolves feed entries against the opened store and
// builds the feed server. Every feed must reference a configured database
// whose replica is a file replica; the server serves that replica read-only.
func newFeedServerFromConfig(cfg *FeedServerConfig, store *litestream.Store) (*httpfeed.Server, error) {
	sc := httpfeed.Config{
		Addr:            cfg.Addr,
		AllowPublicBind: cfg.AllowPublicBind,
	}
	if cfg.MaxEventConns != nil {
		sc.MaxEventConns = *cfg.MaxEventConns
	}
	if cfg.HeartbeatEvery != nil {
		sc.HeartbeatEvery = *cfg.HeartbeatEvery
	}
	if cfg.MaxListEntries != nil {
		sc.MaxListEntries = *cfg.MaxListEntries
	}

	if len(cfg.Feeds) == 0 {
		return nil, fmt.Errorf("feed server requires at least one feed")
	}
	for _, entry := range cfg.Feeds {
		if entry.Auth == nil {
			return nil, fmt.Errorf("feed %q requires an explicit auth block (type: none or type: bearer)", entry.Name)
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

		sc.Feeds = append(sc.Feeds, httpfeed.FeedConfig{
			Name:             entry.Name,
			ReplicaPath:      replicaPath,
			AuthMode:         httpauth.Mode(entry.Auth.Type),
			TokenDigestsPath: entry.Auth.TokenDigestsPath,
		})
	}

	return httpfeed.NewServer(sc)
}

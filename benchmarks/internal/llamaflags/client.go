// Package llamaflags shares llama-server flags between online commands.
package llamaflags

import (
	"context"
	"flag"

	"github.com/dariasmyr/fts-engine/integrations/llamacpp"
	"github.com/dariasmyr/fts-engine/v2/pkg/embedding"
)

// Register returns a factory that discovers the model after flag parsing.
func Register(fs *flag.FlagSet) func(context.Context) (embedding.Client, error) {
	var cfg llamacpp.Config
	fs.StringVar(&cfg.BaseURL, "llama-url", llamacpp.DefaultURL, "single-model llama-server URL")
	fs.StringVar(&cfg.Model, "model", "", "expected server alias without the SHA-256 suffix")
	fs.IntVar(&cfg.ContextTokens, "context-tokens", 0, "expected tokens per sequence (0: discover)")
	fs.StringVar(&cfg.Revision, "llama-revision", "", "immutable revision for an alias without a digest")
	fs.IntVar(&cfg.Dimensions, "dimensions", 0, "expected dimensions (0: discover)")
	fs.StringVar(&cfg.DocumentPrefix, "document-prefix", "", "document prefix")
	fs.StringVar(&cfg.QueryPrefix, "query-prefix", "", "query prefix")
	return func(ctx context.Context) (embedding.Client, error) {
		return llamacpp.New(ctx, cfg)
	}
}

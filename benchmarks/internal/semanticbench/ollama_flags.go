package semanticbench

import (
	"flag"

	"github.com/dariasmyr/fts-engine/integrations/ollama"
)

// OllamaFlags registers the shared model settings for live and dataset runs.
func OllamaFlags(fs *flag.FlagSet, cfg *ollama.Config) {
	fs.StringVar(&cfg.BaseURL, "ollama", "http://localhost:11434", "Ollama base URL")
	fs.StringVar(&cfg.Model, "model", "bge-m3:latest", "embedding model")
	fs.IntVar(&cfg.Dimensions, "dimensions", 0, "expected dimensions (0: discover)")
	fs.StringVar(&cfg.DocumentPrefix, "document-prefix", "", "document prefix")
	fs.StringVar(&cfg.QueryPrefix, "query-prefix", "", "query prefix")
}

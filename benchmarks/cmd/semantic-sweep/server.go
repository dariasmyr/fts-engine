package main

import (
	"context"
	"crypto/sha256"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
)

type serverOptions struct {
	Binary, Model, Name  string
	Port, Context, Batch int
}

func (o *serverOptions) flags(fs *flag.FlagSet) {
	fs.StringVar(&o.Binary, "server", "llama-server", "llama-server executable")
	fs.StringVar(&o.Model, "gguf", "", "embedding model file")
	fs.StringVar(&o.Name, "name", "", "stable model name (default: filename without .gguf)")
	fs.IntVar(&o.Port, "port", 8080, "local HTTP port")
	fs.IntVar(&o.Context, "context", 4096, "tokens per slot")
	fs.IntVar(&o.Batch, "ubatch", 4096, "logical and physical token batch")
}

func (o serverOptions) alias() (string, error) {
	if o.Model == "" || o.Port < 1 || o.Port > 65535 || o.Context < 1 || o.Batch < 1 {
		return "", fmt.Errorf("provide -gguf, a valid port and positive context and ubatch")
	}
	name := o.Name
	if name == "" {
		name = strings.TrimSuffix(filepath.Base(o.Model), ".gguf")
	}
	if strings.TrimSpace(name) == "" || strings.Contains(name, ",") {
		return "", fmt.Errorf("expected a single non-empty model name")
	}
	f, err := os.Open(o.Model)
	if err != nil {
		return "", err
	}
	defer f.Close()
	hash := sha256.New()
	if _, err := io.Copy(hash, f); err != nil {
		return "", err
	}
	return fmt.Sprintf("%s-%x", name, hash.Sum(nil)), nil
}

func (o serverOptions) command(ctx context.Context, alias string, slots int) (*exec.Cmd, error) {
	if slots < 1 || o.Context > 2147483647/slots {
		return nil, fmt.Errorf("invalid slot count or context size")
	}
	cmd := exec.CommandContext(ctx, o.Binary, "-m", o.Model, "--alias", alias, "--embedding",
		"--host", "127.0.0.1", "--port", strconv.Itoa(o.Port), "-np", strconv.Itoa(slots),
		"-c", strconv.Itoa(slots*o.Context), "-b", strconv.Itoa(o.Batch), "-ub", strconv.Itoa(o.Batch))
	cmd.Stderr = os.Stderr
	return cmd, nil
}

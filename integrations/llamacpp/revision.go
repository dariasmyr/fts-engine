package llamacpp

import (
	"context"
	"fmt"
	"io/fs"
	"net/url"
	"regexp"
	"strings"
)

func (c *client) resolveRevision(ctx context.Context, router bool) (string, error) {
	endpoint := "/props"
	if router {
		// Discovery already loaded this route. Don't evict another model if it
		// was unloaded between the metadata and properties requests.
		endpoint += "?model=" + url.QueryEscape(c.alias) + "&autoload=false"
	}
	var props struct {
		Alias string `json:"model_alias"`
		Path  string `json:"model_path"`
	}
	if err := c.request(ctx, endpoint, nil, &props); err != nil {
		return "", fmt.Errorf("llama.cpp: cannot infer revision; set Config.Revision explicitly: %w", err)
	}
	if props.Alias == "" {
		return "", fmt.Errorf("llama.cpp: /props omitted model_alias; set Config.Revision explicitly")
	}
	if props.Alias != c.alias {
		return "", fmt.Errorf("llama.cpp: /props returned model %q, want %q; cannot infer revision", props.Alias, c.alias)
	}
	revision := snapshotRevision(props.Path)
	if revision == "" {
		return "", fmt.Errorf("llama.cpp: no recognizable Hugging Face snapshot for %q; set Config.Revision explicitly", c.alias)
	}
	return revision, nil
}

const repoPart = `\w+(?:[.-]\w+)*`

var (
	snapshotPath = regexp.MustCompile(`(?:^|/)models--(` + repoPart + `)--(` + repoPart +
		`)/snapshots/([a-fA-F0-9]{40})/(.+\.gguf)$`)
	splitGGUF = regexp.MustCompile(`-\d{5}-of-\d{5}\.gguf$`)
)

// The path belongs to the server. Keep only the repository, commit and
// relative filename; never resolve the path on the client's filesystem.
func snapshotRevision(path string) string {
	parts := snapshotPath.FindStringSubmatch(strings.ReplaceAll(path, `\`, "/"))
	if parts == nil {
		return ""
	}
	file := parts[4]
	if !fs.ValidPath(file) || strings.ContainsAny(file, ":\x00\r") || splitGGUF.MatchString(file) {
		return ""
	}
	return "hf:" + parts[1] + "/" + parts[2] + "@" + strings.ToLower(parts[3]) + "/" + file
}

// Package ollama implements a model-bound embedding.Client using Ollama's API.
//
// New verifies the model's digest and capabilities. Model().Revision reports
// that startup digest. Embed sends the configured name or tag, so it cannot
// detect a different revision served under the same name.
//
// Keep the tag bound to the same revision on all servers for the client's
// lifetime. To switch revisions, create a new client and re-embed the documents
// in a new index before searching with it.
package ollama

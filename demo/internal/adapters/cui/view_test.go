package cui

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/charmbracelet/bubbles/textinput"
	tea "github.com/charmbracelet/bubbletea"
	"github.com/charmbracelet/lipgloss"

	"github.com/dariasmyr/fts-engine/demo/internal/domain/models"
)

type testEngine struct {
	SearchEngine
	semantic bool
}

func (e testEngine) Fields() []string      { return []string{"title"} }
func (e testEngine) SemanticEnabled() bool { return e.semantic }
func (testEngine) SearchSemantic(ctx context.Context, _ string, limit int) (*models.SearchResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if limit != 3 {
		return nil, errors.New("wrong query limit")
	}
	return &models.SearchResult{}, nil
}

func TestSearchControlsAndCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	m := newModel(ctx, testEngine{semantic: true}, nil, 10, searchModeSyntax, Info{})
	update := func(msg tea.Msg) {
		next, _ := m.Update(msg)
		m = next.(model)
	}
	update(tea.WindowSizeMsg{Width: 140, Height: 40})
	for _, mode := range []searchMode{searchModePlain, searchModeSemantic} {
		update(tea.KeyMsg{Type: tea.KeyCtrlT})
		if m.mode != mode {
			t.Fatalf("got mode %s, want %s", m.mode, mode)
		}
	}
	m.limitInput.SetValue("3")
	m.applyLimit()
	update(m.runSearch("unknown")())
	if m.lastError != nil || !strings.Contains(m.View(), "nothing matched") {
		t.Fatalf("empty search: %v, %s", m.lastError, m.View())
	}
	cancel()
	update(m.runSearch("city")())
	if !errors.Is(m.lastError, context.Canceled) || m.searching || !strings.Contains(m.View(), "search failed") {
		t.Fatalf("canceled search: %v, %s", m.lastError, m.View())
	}
	m.engine = testEngine{}
	m.mode = searchModePlain
	update(tea.KeyMsg{Type: tea.KeyCtrlT})
	if m.mode != searchModeSyntax {
		t.Fatalf("lexical-only mode switched to %s", m.mode)
	}
}

func TestSearchInputFitsAfterResize(t *testing.T) {
	m := model{searchInput: textinput.New(), limitInput: textinput.New()}
	m.searchInput.Prompt = "fts> "
	m.searchInput.SetValue("my query")
	for _, size := range []tea.WindowSizeMsg{
		{Width: 80, Height: 24}, {Width: 140, Height: 32}, {Width: 180, Height: 40},
		{Width: minWidth, Height: minHeight},
	} {
		next, _ := m.Update(size)
		m = next.(model)
		view := m.View()
		if !strings.Contains(view, "fts> my query") || lipgloss.Height(view) > size.Height || lipgloss.Width(view) > size.Width {
			t.Errorf("search layout at %dx%d: got %dx%d", size.Width, size.Height, lipgloss.Width(view), lipgloss.Height(view))
		}
	}
}

func TestModelSectionSystemUsesModeSpecificIndexDetails(t *testing.T) {
	t.Parallel()

	info := Info{
		Engine:         "lexical-engine",
		Index:          "lexical-index",
		Scorer:         "lexical-scorer",
		Profile:        "lexical-profile",
		Filter:         "lexical-filter",
		SemanticEngine: "semantic-engine",
		SemanticIndex:  "semantic-index",
		Version:        "test-version",
	}
	tests := []struct {
		name      string
		mode      searchMode
		want      []string
		doNotWant []string
	}{
		{
			name:      "syntax shows lexical details",
			mode:      searchModeSyntax,
			want:      []string{"lexical-engine", "lexical-index", "lexical-scorer", "lexical-profile", "lexical-filter", "title"},
			doNotWant: []string{"semantic-engine", "semantic-index"},
		},
		{
			name:      "semantic hides lexical details",
			mode:      searchModeSemantic,
			want:      []string{"semantic-engine", "semantic-index", "test-version"},
			doNotWant: []string{"lexical-engine", "lexical-index", "lexical-scorer", "lexical-profile", "lexical-filter", "shape", "fields"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			now := time.Now()
			output := (model{
				mode:      tt.mode,
				info:      info,
				fields:    []string{"title"},
				startTime: now,
				now:       now,
			}).sectionSystem(40)

			for _, value := range tt.want {
				if !strings.Contains(output, value) {
					t.Errorf("system section omitted %q:\n%s", value, output)
				}
			}
			for _, value := range tt.doNotWant {
				if strings.Contains(output, value) {
					t.Errorf("system section contains unrelated %q:\n%s", value, output)
				}
			}
		})
	}
}

func TestModelSectionDiagnosticsUsesSemanticMetrics(t *testing.T) {
	t.Parallel()

	output := (model{diagnostics: &models.SearchDiagnostics{
		LogicalQueryType:     "semantic",
		ExecutionStrategy:    "hnsw",
		IndexSearches:        2,
		ConfiguredEfSearch:   8,
		AppliedEfSearch:      5,
		CandidateChunks:      4,
		CandidateDocs:        3,
		VisitedNodes:         12,
		DistanceComputations: 12,
		RejectedNodes:        2,
		MatchedDocs:          3,
		ReturnedDocs:         2,
	}}).sectionDiagnostics(40)

	for _, value := range []string{
		"configured_ef", "applied_ef", "candidate_chunks", "candidate_docs",
		"visited_nodes", "distances", "rejected_nodes",
	} {
		if !strings.Contains(output, value) {
			t.Errorf("semantic diagnostics omitted %q:\n%s", value, output)
		}
	}
	for _, value := range []string{"tokens", "fields", "keys", "checks", "postings"} {
		if strings.Contains(output, value) {
			t.Errorf("semantic diagnostics contains lexical metric %q:\n%s", value, output)
		}
	}
}

// Package document defines the input shared by lexical and semantic search.
package document

type ID string

const DefaultField = "_default"

type Document struct {
	ID     ID
	Fields map[string]FieldData
}

type FieldData struct {
	Text  string
	Value string
}

// Content returns Text when nonempty, falling back to Value.
func (f FieldData) Content() string {
	if f.Text != "" {
		return f.Text
	}
	return f.Value
}

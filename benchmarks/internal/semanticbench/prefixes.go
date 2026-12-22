package semanticbench

import "flag"

// PrefixFlags applies model defaults after parsing, preserving explicit empty flags.
func PrefixFlags(fs *flag.FlagSet, model, document, query *string) func() {
	fs.StringVar(document, "document-prefix", "", "document prefix (Nomic: 'search_document: ')")
	fs.StringVar(query, "query-prefix", "", "query prefix (Nomic: 'search_query: ')")
	return func() {
		if *model != "nomic-embed-text:latest" && *model != "nomic-embed-text" {
			return
		}
		docDefault, queryDefault := true, true
		fs.Visit(func(f *flag.Flag) {
			switch f.Name {
			case "document-prefix":
				docDefault = false
			case "query-prefix":
				queryDefault = false
			}
		})
		if docDefault {
			*document = "search_document: "
		}
		if queryDefault {
			*query = "search_query: "
		}
	}
}

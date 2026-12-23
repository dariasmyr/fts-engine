// Package ftspreset provides ready-to-use FTS configuration presets.
package ftspreset

import (
	"github.com/tryemys/emys/v2/pkg/fts"
	"github.com/tryemys/emys/v2/pkg/textproc"
)

func English() *fts.Option {
	return fts.WithPipeline(textproc.DefaultEnglishPipeline())
}

func Russian() *fts.Option {
	return fts.WithPipeline(textproc.DefaultRussianPipeline())
}

func Multilingual() *fts.Option {
	return fts.WithPipeline(textproc.DefaultMultilingualPipeline())
}

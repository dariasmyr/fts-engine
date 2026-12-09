package vector

import "github.com/dariasmyr/fts-engine/v2/pkg/vector/internal/vecmath"

// Value is a vector produced by a compatible Spec. Its components are
// validated, canonicalized, and normalized. A value returned by PrepareInto
// remains valid while its destination buffer is unchanged. The zero value is
// invalid.
type Value vecmath.Value[Metric, Normalization]

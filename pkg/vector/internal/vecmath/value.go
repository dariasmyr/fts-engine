// Package vecmath shares prepared vector storage and distance kernels between
// vector and matrix without exposing their backing slices publicly.
package vecmath

// Value carries prepared components and their metric and normalization.
// vector.Value uses this representation but does not inherit its methods.
type Value[M, N comparable] struct {
	components    []float32
	metric        M
	normalization N
}

func Prepared[M, N comparable](components []float32, metric M, normalization N) Value[M, N] {
	return Value[M, N]{components: components, metric: metric, normalization: normalization}
}

// Components returns a borrowed slice; callers must not mutate it.
func (v Value[M, N]) Components() []float32 { return v.components }

func (v Value[M, N]) Matches(dimensions int, metric M, normalization N) bool {
	return len(v.components) == dimensions && v.metric == metric && v.normalization == normalization
}

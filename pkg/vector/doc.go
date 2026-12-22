// Package vector prepares vectors, stores Float32 and Int8 matrices in RAM,
// and streams canonical Float32 rows in the SVEC format.
//
// Cosine distance is the only metric. A [Spec] fixes the dimensions and
// normalizes nonzero inputs to unit length. [Spec.Prepare] produces a
// reusable [Vector]; [NewQuery] binds it to a single search so its Int8
// encoding can be reused across batches without sharing mutable query state.
//
// [NewMatrix] selects the representation for a set of raw rows. Use
// [Matrix.DistanceRows] when both operands are stored, and [Matrix.DistanceQuery]
// when searching from an external value. Both accept one to four targets.
// [NewFloat32MatrixFromVectors] copies prepared rows directly into immutable
// Float32 storage. [Read] and [Write] preserve these exact
// rows; the lossy Int8 representation is used only for in-memory scoring.
package vector

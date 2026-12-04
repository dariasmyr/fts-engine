// Package store provides in-memory vector storage. Mutable appends rows and
// seals them into an immutable Dense. Read and Write stream the SVEC format;
// a Dense does not retain its source file.
package store

// Package persistence saves and loads semantic indexes and model-backed
// services using immutable generations.
//
// [Save] and [SaveService] save an already committed index and reject
// pending changes. [CommitAndSave] and [CommitAndSaveService] save the
// candidate with pending changes before publishing it for search. All four
// require [SaveOptions.ExpectedCurrentGeneration] and return the newly
// assigned generation on success.
// [CompactAndSave] and [CompactAndSaveService] apply the same protocol to
// compaction. A policy that selects nothing skips storage and returns a zero
// generation. A manual no-op still checks CURRENT and writes a new generation.
//
// Service saves use the service's own model pipeline and reject overrides.
// Raw index saves accept an optional pipeline as a caller assertion; they
// cannot verify which model produced the vectors.
//
// [Load] without a client returns only the raw index. With a matching client,
// it returns only the model-backed service, without exposing its mutable index.
// Both results are fully in memory: search does not reopen persisted files.
// [ReadCurrentMetadata] reads the stored contract without an embedding client
// or opening segment objects. It still decodes the complete semantic state,
// so its cost grows with the rows.
//
// The first generation fixes the index identity, complete index.Config, optional
// PipelineConfig, and raw/model-backed persistence mode for a root. Later writes
// reject incompatible contracts before creating generation data or replacing
// CURRENT.
//
// The package persists a committed semantic index state as a sequence of
// immutable generations. A generation references immutable semantic segment
// objects and contains the logical state required to restore the index.
//
// # Storage model
//
// A persistence root has the following logical layout:
//
//	root/
//	    LOCK
//	    CURRENT
//
//	    objects/
//	        segments/
//	            seg-<hash>/
//	                vectors.bin
//	                graph.bin
//
//	    generations/
//	        00000000000000000001/
//	            manifest.bin
//	            index-metadata.bin
//
//	        00000000000000000002/
//	            manifest.bin
//	            index-metadata.bin
//
// Segment objects contain immutable search data:
//
//   - vectors.bin contains the canonical vector matrix;
//   - graph.bin contains the HNSW graph.
//
// Segment objects are content-addressed and may be reused by multiple
// generations. If CURRENT references a segment with the same logical ID, a
// save computes the sizes and hashes of the candidate's encoded files without
// writing them. When both refs match, the save verifies the existing files
// without syncing them again. A missing or corrupt matching object fails the
// save. Without a match, the save writes a temporary object and installs it
// at its content address, or verifies and syncs the existing object there
// and discards the temporary copy.
// Only SVEC v3 is supported. Indexes containing v2 vectors must be rebuilt.
//
// A generation represents one complete committed snapshot. Its manifest
// references the segment objects and the index metadata file.
//
// index-metadata.bin stores the SSTA record required to resume writes after
// restore, including configuration, index version and allocation
// metadata, vector-to-chunk mappings, and liveness information. Service-aware
// generations additionally contain the immutable model pipeline configuration.
//
// # CURRENT and saving
//
// CURRENT identifies the generation visible to readers. It contains the
// generation ID and the hash of that generation's manifest.
//
// Saving a new generation follows this model:
//
//	index.Index
//	    ↓
//	committed snapshot
//	    ↓
//	write/reuse immutable segment objects
//	    ↓
//	write index-metadata.bin
//	    ↓
//	write manifest.bin
//	    ↓
//	install immutable generation
//	    ↓
//	atomically replace CURRENT
//
// Installing a generation directory does not make that generation committed.
// The commit point is the successful replacement of CURRENT.
//
// This allows Save to leave an orphan generation after a crash without
// making partially saved state visible.
//
// Vectors, graphs, and index metadata are encoded in bounded blocks. The
// filesystem writer flushes buffered output, syncs and closes each file before
// it can be referenced by a generation or installed as CURRENT. Directory
// installation and directory sync are separate steps under the root lock.
//
// # Loading
//
// Load performs the reverse operation:
//
//	CURRENT
//	    ↓
//	generation manifest
//	    ↓
//	semantic state + referenced segment objects
//	    ↓
//	index.Restore
//	    ↓
//	index.Index
//
// Normal Load follows CURRENT exactly. It does not scan for newer generations
// or automatically promote orphan generations.
// Vector, graph and metadata payloads are decoded in bounded blocks; the
// restored index, including its vector matrices and graphs, still resides in RAM.
//
// Recovery of an explicitly selected generation is performed separately by
// SetCurrentGeneration.
//
// # Concurrency
//
// All saves, Load, ReadCurrentMetadata, SetCurrentGeneration, and Prune
// hold an exclusive filesystem lock for the duration of their filesystem
// operation. This prevents CURRENT replacement or pruning while a generation
// is being loaded.
//
// Writable locking is supported on Linux, macOS, and FreeBSD. On Windows and
// other platforms these operations return ErrLockUnsupported. This is intentionally
// stricter than ftspersist, which has a Windows LockFileEx implementation.
//
// Durable commit and compaction require no caller-side mutex. The index holds
// its mutation gate through candidate preparation, the BeforePublish callback
// that saves the candidate, and in-memory publication.
// Concurrent mutations wait; search continues against the previous immutable
// view until persistence succeeds.
//
// If optimistic generation matching or filesystem persistence fails before
// CURRENT replacement, the candidate is not searchable and its mutations remain
// pending for retry. An error after CURRENT replacement may be ErrIndeterminate;
// the matching candidate is made searchable because CURRENT may already
// reference it, and a subsequent Load determines which generation is current.
//
// Prune acquires the same exclusive filesystem lock. It retains CURRENT and
// the requested number of valid committed generations, then removes only
// recognized unreachable storage entries. Unknown entries and symlinks are
// left untouched.
//
// # Successful writes
//
// All saves, SetCurrentGeneration, and Prune sync changed files and affected
// directories before they return successfully.
//
// Saves assume that unchanged segment objects referenced by CURRENT are already
// durable. When importing a copied or externally restored root, ensure that
// its files and directories are durable before using it for saves.
//
// # Integrity
//
// Persisted files are validated using format-specific checksums and file
// references containing file size and SHA-256 hashes.
//
// The package also validates file and directory paths before opening persisted
// objects and rejects unsupported versions, malformed data, invalid references,
// symlinks where they are not allowed, and configured resource-limit violations.
// Checksums provide accidental-corruption detection and integrity between
// referenced files; they do not authenticate a root controlled by an attacker.
// Callers must therefore protect the filesystem root from unauthorized or
// uncoordinated writers.
package persistence

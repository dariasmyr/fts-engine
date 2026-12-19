// Package index implements a mutable document-level semantic index over
// chunk embeddings. Mutations are staged until Commit publishes an immutable
// IndexView. Search and DocumentIDs read only committed state.
//
// New creates an in-memory index. For durable writes, use [Create]
// or [Open] and call Store.Index. Commit and Compact then save through
// that store before publishing the new view. Physical segments and snapshots
// are internal to the engine.
// Document and query encoding live in semantic/encoding,
// while semantic/service coordinates encoders with an Index.
//
// # Durable indexes
//
// [Create] publishes an empty generation. [Open] restores CURRENT, verifies
// its files and syncs them and their directories before enabling writes.
// Use [Store.Index] for staging, Commit, Compact and search. After
// [ErrStaleGeneration] or [ErrIndeterminate], discard that writer and Open
// again. Pending changes are not transferred. [Inspect] is not a sync barrier.
//
// SMAN v7 records the parent ID and manifest hash. Earlier formats require
// rebuilding the index. Writers compare both parts of the current locator:
// restoring the exact same manifest is allowed, reusing its ID alone is not.
//
// Commit and Compact publish changed candidates before making them searchable.
// No-op operations skip storage. Inspect checks metadata without loading segments.
// Raw callers supplying a pipeline are responsible for the origin of their rows.
//
// The first generation fixes the index identity, stored Float32 config, optional
// PipelineContract, and raw/model-backed persistence mode for a root. Later writes
// reject incompatible contracts before creating generation data or replacing
// CURRENT. OpenOptions.Representation selects the search matrix in RAM.
// It does not rebuild existing graph topology. New or rebuilt graphs use
// the active representation, so search results can differ.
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
// Store writes prepared Float32 rows independently of the search matrix.
// New rows are borrowed from the pending batch. Rebuilding a segment streams
// older rows from the bound generation's SVEC files in VectorID order, even
// for Float32 search. The source files are checked through their final hashes.
// No second full matrix is retained and searches perform no storage I/O.
//
// Unchanged segments keep their content-addressed objects. Store checks row
// metadata and physical identity (or the encoded graph on a cache miss), then
// verifies both files before reuse. A missing or corrupt object fails the save.
// New objects are installed from temporary directories. An existing object
// at the same address is verified and synced before discarding the temporary copy.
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
//	candidate snapshot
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
// This allows a write to leave an orphan generation after a crash without
// making partially saved state visible.
//
// Vectors, graphs, and index metadata are encoded in bounded blocks. The
// filesystem writer flushes buffered output, syncs and closes each file before
// it can be referenced by a generation or installed as CURRENT. Directory
// installation and directory sync are separate steps under the root lock.
//
// # Loading
//
// Open performs the reverse operation:
//
//	CURRENT
//	    ↓
//	generation manifest
//	    ↓
//	semantic state + referenced segment objects
//	    ↓
//	internal index restoration
//	    ↓
//	index.Index
//
// Open follows CURRENT exactly. It does not scan for newer generations
// or automatically promote orphan generations.
// Vector, graph and metadata payloads are decoded in bounded blocks; the
// restored index, including its vector matrices and graphs, still resides in RAM.
//
// Recovery of an explicitly selected generation is performed separately by
// RestoreGeneration.
//
// # Concurrency
//
// All saves, Open, Inspect, RestoreGeneration, and Prune
// hold an exclusive filesystem lock for the duration of their filesystem
// operation. This prevents CURRENT replacement or pruning while a generation
// is being loaded.
//
// Writable locking is supported on Linux, macOS, and FreeBSD. On Windows and
// other platforms these operations return ErrLockUnsupported. This is intentionally
// stricter than ftspersist, which has a Windows LockFileEx implementation.
//
// Durable commit and compaction require no caller-side mutex. The index holds
// its mutation gate through candidate preparation, synchronous persistence,
// and in-memory publication.
// Concurrent mutations wait; search continues against the previous immutable
// view until persistence succeeds.
//
// If optimistic generation matching or filesystem persistence fails before
// CURRENT replacement, the candidate is not searchable and its mutations remain
// pending. Only retry on a ready store. An error after CURRENT replacement may be ErrIndeterminate;
// the matching candidate is made searchable because CURRENT may already
// reference it, and a subsequent Open determines which generation is current.
//
// Prune counts CURRENT toward retention and follows its parent links, never
// filling gaps with unrelated generations. A missing ancestor directory ends
// available history; a damaged required ancestor stops pruning before deletion.
// Generation removals are synced before deleting unreachable objects. Unknown
// entries and symlinks are left untouched. Recovery assumes a stable root,
// cooperating writers, atomic same-directory rename and working file and
// directory sync. External copies must be complete and durable before use.
//
// # Successful writes
//
// All saves, RestoreGeneration, and Prune sync changed files and affected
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
package index

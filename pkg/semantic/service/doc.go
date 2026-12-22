// Package service coordinates semantic input encoding and index operations.
//
// [New] creates an in-memory service by default. Setting Config.Persistence
// creates an empty generation without overwriting an existing store. [Open]
// checks the client's model before loading segments and restores the saved
// pipeline. [NewWithEncoders] accepts custom encoders for memory-only indexes.
// [SearchOptions] applies to one query.
//
// [Service.Commit] and [Service.Compact] persist changes on a bound store.
// No-ops skip storage. After a stale or indeterminate write, stop using the
// service and reopen before reconciling changes. [Service.Statistics] reports
// committed counts, pending work and a separate diagnostic storage status.
package service

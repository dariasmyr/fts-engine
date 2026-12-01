// Package storage manages the physical semantic index layout, immutable segment
// objects and generation files, and locked publication of CURRENT. One
// Operation owns the layout and settings for the lifetime of the root lock.
// Codecs handle wire data; the operation owns file lifetimes and installation.
// It does not choose generations, enforce index compatibility, or publish an
// in-memory index.
package storage

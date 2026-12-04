package statecodec

import (
	"bytes"
	"context"
	"github.com/dariasmyr/fts-engine/v2/internal/binio"
	"github.com/dariasmyr/fts-engine/v2/internal/binio/record"
	"math"
)

func EncodeState(value State, limits Config) ([]byte, binio.FileRef, error) {
	state, err := PrepareState(value, limits)
	if err != nil {
		return nil, binio.FileRef{}, err
	}
	var data bytes.Buffer
	if state.size <= uint64(math.MaxInt) {
		data.Grow(int(state.size))
	}
	ref, err := state.Write(context.Background(), &data)
	if err != nil {
		return nil, binio.FileRef{}, err
	}
	return data.Bytes(), ref, nil
}

func DecodeState(data []byte, limits Config) (State, error) {
	if err := validateLimits(limits); err != nil {
		return State{}, err
	}
	d, err := record.NewInput(data, "SSTA", stateVersion, limits.Limits)
	if err != nil {
		return State{}, err
	}
	return decodeState(d, limits)
}

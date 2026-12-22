package index

import (
	"bytes"
	"context"
	"math"

	"github.com/dariasmyr/fts-engine/v2/internal/binio"
	"github.com/dariasmyr/fts-engine/v2/pkg/semantic/index/internal/statecodec"
)

func encodeState(value storedState, limits statecodec.Limits) ([]byte, binio.FileRef, error) {
	state, err := statecodec.Prepare(&value, limits)
	if err != nil {
		return nil, binio.FileRef{}, err
	}
	var data bytes.Buffer
	if state.Size() <= uint64(math.MaxInt) {
		data.Grow(int(state.Size()))
	}
	ref, err := state.Write(context.Background(), &data)
	if err != nil {
		return nil, binio.FileRef{}, err
	}
	return data.Bytes(), ref, nil
}

func decodeState(data []byte, limits statecodec.Limits) (storedState, error) {
	var state storedState
	err := statecodec.Decode(data, limits, &state)
	if err != nil {
		return storedState{}, err
	}
	return state, nil
}
